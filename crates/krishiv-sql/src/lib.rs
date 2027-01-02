// SPDX-License-Identifier: Apache-2.0
//! Spark SQL parsing (layer L3).
//!
//! [`parse_query`] parses a Spark 4.2 query statement (`SELECT`, `WITH`,
//! `VALUES`, `TABLE`, `FROM ... SELECT`, set operations) into the syntax tree
//! of [`ast`], whose nodes carry source spans; [`parse_statement`] also
//! accepts commands (`SET`, `RESET`, `CREATE`/`DROP` views, tables,
//! namespaces and SQL-bodied functions, `USE`) and `EXPLAIN`. [`parse_data_type`],
//! [`parse_table_schema`] and [`parse_ddl_type`] parse type strings with the
//! same grammar. The parser is hand-written:
//! a lexer ([`lexer`]) and a recursive-descent parser with precedence
//! climbing for expressions. Errors are Spark's error classes
//! ([`ParseError`]).
//!
//! ```
//! use krishiv_sql::{parse_query, ParserOptions};
//!
//! let sql = "SELECT a, count(*) FROM t GROUP BY a";
//! let q = parse_query(sql, &ParserOptions::default()).unwrap();
//! assert_eq!(q.span.text(sql), sql);
//!
//! let e = parse_query("SELECT 1 +", &ParserOptions::default()).unwrap_err();
//! assert_eq!(
//!     e.error.to_string(),
//!     "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input. SQLSTATE: 42601"
//! );
//! ```

#![forbid(unsafe_code)]

mod app_limits;
pub mod ast;
mod check;
mod check_rule;
mod classify;
mod error;
pub mod explain_incremental;
#[cfg(feature = "lower")]
mod frontend;
mod generated {
    pub(crate) mod letters;
}
mod keywords;
pub use keywords::{SQL_KEYWORDS, sql_keywords};
pub mod lexer;
#[cfg(feature = "lower")]
mod lower;
mod params;
mod parser;
mod providers;
mod reads;
mod redact;
mod summary;
mod types;
mod validate;

pub use app_limits::{
    AUTO_MERGE_KEY, app_refusal, is_app_refused_setting, is_schema_change_option,
};
pub use check::{TextError, check_text, deepest_nesting, statement_ranges};
pub use check_rule::{CheckRule, IncompleteReason, OwnOptions, check_rule};
pub use classify::{
    ExplainKind, StatementClass, Target, TargetObject, classify, classify_with, explain_kind,
    immediate_statement, immediate_text, needs_cluster_manage, statement_queries,
    statement_targets,
};
pub use error::{ParseError, parse_exception_suffix};
#[cfg(feature = "lower")]
pub use frontend::Frontend;
#[cfg(feature = "lower")]
pub use lower::{
    lower, lower_definition, lower_expression, lower_identified, lower_select_item, lower_with,
    parse_and_lower, parse_and_lower_named_expression,
};
pub use params::{ParameterMarker, parameter_markers};
pub use parser::delta::{DELTA_EXTENSION, delta_grammar_on};
pub use providers::PROVIDER_CLASSES;
pub use reads::{is_bare_default, shared_from_query, statement_reads};
pub use redact::{is_engine_source, redact_sql};
pub use summary::{mask_literals, query_summary, sanitize_query_text};

/// The deepest tree the parser builds, counted in nested expressions,
/// queries and relations; deeper statements fail with
/// `FAILED_TO_PARSE_TOO_COMPLEX` at the span of the whole statement (Spark's
/// query context for it). It equals the logical-plan IR's depth cap, and it
/// bounds the parser's recursion, so parsing never overflows the stack.
/// Spark has no fixed cap: its parser fails when the JVM stack runs out.
pub const MAX_DEPTH: usize = 1000;

/// Spark's default `spark.sql.sources.bucketing.maxBuckets`.
pub const DEFAULT_MAX_BUCKETS: u64 = 100_000;

/// The Spark session configs that change how SQL parses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParserOptions {
    /// `spark.sql.ansi.enabled` and `spark.sql.ansi.enforceReservedKeywords`:
    /// reserved keywords are never identifiers.
    pub enforce_reserved_keywords: bool,
    /// `spark.sql.ansi.enabled` and `spark.sql.ansi.doubleQuotedIdentifiers`:
    /// `"x"` is an identifier, not a string.
    pub double_quoted_identifiers: bool,
    /// `spark.sql.ansi.enabled` and `spark.sql.ansi.relationPrecedence`: a join binds tighter than
    /// a comma in `FROM`, so `a, b JOIN c` is `a, (b JOIN c)`. Off (Spark's default), it is
    /// `(a, b) JOIN c`.
    pub ansi_relation_precedence: bool,
    /// `spark.sql.legacy.setopsPrecedence.enabled`: all set operators have
    /// one precedence.
    pub legacy_setops_precedence: bool,
    /// `spark.sql.parser.escapedStringLiterals`: backslashes in string
    /// literals are kept as written.
    pub escaped_string_literals: bool,
    /// `spark.sql.legacy.bangEqualsNot`: `!` may stand for `NOT` inside a
    /// predicate (`a ! IN (1)`).
    pub legacy_bang_equals_not: bool,
    /// `spark.sql.legacy.identifierClause`: only the legacy
    /// `IDENTIFIER(expression)` function syntax is allowed;
    /// `IDENTIFIER('name')` is not an identifier.
    pub legacy_identifier_clause: bool,
    /// `spark.sql.legacy.interval.enabled`: an interval literal may mix
    /// year-month and day-time fields.
    pub legacy_interval: bool,
    /// `spark.sql.legacy.consecutiveStringLiterals.enabled`: doubled quotes
    /// inside string literals are dropped (`'a''b'` is `ab`), instead of
    /// read as one quote character (`a'b`). Adjacent literals concatenate
    /// either way.
    pub consecutive_string_literals: bool,
    /// Before Spark 4.1 a doubled quote ends one string literal and starts the next, so it joins
    /// two literals where Spark reads several and is a syntax error where it reads one.
    pub adjacent_quoted_literals: bool,
    /// `spark.sql.timestampType = TIMESTAMP_NTZ`: a `TIMESTAMP '...'`
    /// literal without a zone is a `TIMESTAMP_NTZ`.
    pub timestamp_ntz: bool,
    /// `spark.sql.sources.bucketing.maxBuckets`: a bucket count above it
    /// fails with `INVALID_BUCKET_COUNT`.
    pub max_buckets: u64,
    /// `spark.sql.parser.singleCharacterPipeOperator.enabled` (on by
    /// default): `|` followed by a pipe operator keyword is the pipe
    /// operator `|>`, never a bitwise or.
    pub single_character_pipe_operator: bool,
    /// `spark.sql.caseSensitive`: names in a script (labels, `FOR` variables, conditions) compare
    /// exactly instead of after lower-casing.
    pub case_sensitive: bool,
    /// `spark.sql.legacy.viewSchemaBindingMode` (on by default): a view may
    /// take `WITH SCHEMA ...`; off, the clause is `FEATURE_NOT_ENABLED`.
    pub view_schema_binding: bool,
    /// `spark.sql.parser.quotedRegexColumnNames`: a backquoted name in a select item is a regular
    /// expression over the column names.
    pub quoted_regex_column_names: bool,
    /// `spark.sql.legacy.parser.havingWithoutGroupByAsWhere`: a `HAVING` with no `GROUP BY` over
    /// a select list with no aggregate call filters rows like `WHERE`.
    pub having_without_group_by_as_where: bool,
    /// `spark.sql.collation.schemaLevel.enabled` (off in Spark 4.2): a schema may take
    /// `DEFAULT COLLATION`; off, `ALTER SCHEMA .. DEFAULT COLLATION` is
    /// `UNSUPPORTED_FEATURE.SCHEMA_LEVEL_COLLATIONS`.
    pub schema_level_collations: bool,
    /// Spark 4.3's type grammar (the session's profile is Spark 4.3 or later; not a Spark
    /// config): `TIME(p)` takes `p` up to 9, `TIMESTAMP[_NTZ|_LTZ](p)` is read (6 is the
    /// microsecond type, 7..=9 the nanosecond types, refused as Spark's default refuses them),
    /// and a `TIME` literal keeps up to 9 fractional digits. Off, the Spark 4.2 grammar.
    pub spark_4_3: bool,
    /// Spark 3.5's grammar (not a Spark config: the session sets it when its profile is before
    /// Spark 4.0; off by default, so a direct caller gets the 4.x grammar): `WITHIN GROUP`
    /// follows only the bare, unquoted `percentile_cont` / `percentile_disc` of one positional
    /// argument and takes one sort item (`SqlBaseParser.g4` rule `percentile` at v3.5.x), so a
    /// qualified or quoted name, `DISTINCT`, a named argument, a null treatment or a second
    /// ordering there is `PARSE_SYNTAX_ERROR`. There is also no `collateClause`, so `COLLATE`
    /// after an expression or a `STRING`/`CHAR`/`VARCHAR` type is an ordinary identifier
    /// (`SELECT 'a' COLLATE` names the column `COLLATE`; `CAST('a' AS STRING COLLATE x)` is
    /// `PARSE_SYNTAX_ERROR` at `COLLATE`). Nor is there a pipe operator: `|>` is a `|` and a `>`,
    /// so a pipe query is `PARSE_SYNTAX_ERROR` at the `|`.
    pub spark_3_5_grammar: bool,
    /// Whether the grammar has table constraints (`CHECK`, `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`,
    /// `ALTER TABLE .. ADD | DROP CONSTRAINT`), as Spark 4.1 and later. Off, their words are names. Not a Spark
    /// config: the session sets it from its profile.
    pub table_constraints: bool,
    /// `spark.sql.timestampNanosTypes.enabled` (internal in Spark 4.3, off): Spark builds the
    /// nanosecond timestamp types when on; Krishiv has none yet, so under [`Self::spark_4_3`]
    /// a nanosecond type is `KRISHIV_UNSUPPORTED_FEATURE` instead of `FEATURE_NOT_ENABLED`.
    pub timestamp_nanos_types: bool,
    /// `spark.sql.join.asofJoin.enabled` (Spark 4.3, off by default): an as-of
    /// join runs; off, it is `UNSUPPORTED_FEATURE.ASOF_JOIN`. Without
    /// [`spark_4_3_grammar`](Self::spark_4_3_grammar) it also decides the grammar:
    /// `ASOF JOIN` after a relation starts an as-of join only with it on.
    pub asof_join: bool,
    /// `spark.sql.timeTravel.atSyntax.enabled` (on by default): a table name may carry an `@v123` or
    /// `@yyyyMMddHHmmssSSS` time travel suffix.
    pub time_travel_at_syntax: bool,
    /// `krishiv.experimental.streaming.temporalJoin.enabled` (off by default, 0.4 S18): a column in
    /// the `FOR SYSTEM_TIME AS OF` clause of a join's right side asks for a temporal join. Off, a
    /// column there is Spark's `_LEGACY_ERROR_TEMP_0056`.
    pub temporal_join: bool,
    /// `krishiv.experimental.streaming.lookupJoin.enabled` (off by default, 0.4 S18): a `LOOKUP(r)`
    /// hint naming a join's right side asks for a lookup join. Off, the hint is ignored.
    pub lookup_join: bool,
    /// `spark.sql.crossJoin.enabled` (on by default): off, a `NEAREST BY` join (a bounded cross product
    /// inside) is `NEAREST_BY_JOIN.CROSS_JOIN_NOT_ENABLED`.
    pub cross_join: bool,
    /// `spark.sql.operatorPipeSyntaxEnabled` (on by default): off, a query with a pipe operator is
    /// `_LEGACY_ERROR_TEMP_0035`. Spark 3.5 has neither the setting nor the operator, so it
    /// has no effect under [`spark_3_5_grammar`](Self::spark_3_5_grammar).
    pub operator_pipe_syntax: bool,
    /// `spark.sql.allowNamedFunctionArguments` (on by default): off, a named argument (`f(a => 1)`)
    /// of a function or table function is `NAMED_PARAMETER_SUPPORT_DISABLED`.
    pub named_function_arguments: bool,
    /// Spark 4.3 grammar: `UNNEST(..)` in `FROM` (off, it is an ordinary table function),
    /// `SHOW TABLES | TABLE EXTENDED | PARTITIONS ... AS JSON` (off, `PARSE_SYNTAX_ERROR`) and
    /// `INSERT INTO t (columns) REPLACE ...` takes a column list before `REPLACE`; the as-of branch of
    /// `joinRelation` is there whatever `asof_join` says, so `t ASOF JOIN q MATCH_CONDITION (t.a >= q.a)` is an
    /// as-of join (refused while `asof_join` is off) where Spark 4.2 reads `ASOF` as `t`'s alias, and `| ASOF`
    /// starts a pipe operator. `CREATE STREAMING TABLE ... FLOW AUTO CDC` and `CREATE FLOW ... AS AUTO CDC INTO`
    /// parse only with it.
    /// Off (Spark 4.2), the list is the insert's own and the statement fails at `REPLACE` with
    /// `PARSE_SYNTAX_ERROR`. Not a Spark config: the session sets it from its profile.
    pub spark_4_3_grammar: bool,
    /// The `INSERT` grammar of Spark 4.1 and before: no alias on the target or after the rows, no
    /// `REPLACE ON` or `REPLACE USING`, no `BY NAME` before `REPLACE`, no `WITH SCHEMA EVOLUTION`; each is
    /// `PARSE_SYNTAX_ERROR`. Not a Spark config: the session sets it from its profile.
    pub spark_4_1_grammar: bool,
    /// Spark 4.2 names of temporary functions: one may be qualified with `session` or
    /// `system.session`, and any other qualifier is `INVALID_TEMP_OBJ_QUALIFIER`. Off, a
    /// temporary function's name has one part. `CREATE TEMPORARY VIEW` takes the same two
    /// qualifiers while this is on, and a call qualified `builtin` or `system.builtin` is marked
    /// [`Function::builtin`](ast::Function) (a generator so named lowers as one). Not a Spark config: the session sets it from its
    /// profile.
    pub qualified_temp_functions: bool,
    /// delta-spark's grammar (`VACUUM`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`) is tried before
    /// Spark's on every statement, as `DeltaSparkSessionExtension` does: a statement it does not
    /// match to the end is parsed as usual (design `0.4-delta-D1.md` §2). Not a Spark config: the
    /// session sets it with [`delta_grammar_on`].
    pub delta_grammar: bool,
    /// Spark 4.1 grammar: `STREAM t` and `STREAM(t)` read a relation as a stream. Before, `STREAM` is a name like any
    /// other.
    pub stream_relations: bool,
}

impl Default for ParserOptions {
    /// Spark's default configs, with the grammar of the default profile (Spark 4.3).
    fn default() -> Self {
        Self::from_conf(|_| None)
    }
}

impl ParserOptions {
    /// These options with the grammar of a Spark release, given as its code (`42` for Spark 4.2; a
    /// session profile's `code()`). The eight fields that follow the release and no Spark config:
    /// [`Self::spark_4_3`], [`Self::spark_4_3_grammar`], [`Self::spark_4_1_grammar`],
    /// [`Self::spark_3_5_grammar`], [`Self::table_constraints`], [`Self::qualified_temp_functions`],
    /// [`Self::adjacent_quoted_literals`] and [`Self::stream_relations`].
    #[must_use]
    pub const fn for_release(self, code: u8) -> Self {
        Self {
            spark_4_3: code >= 43,
            spark_4_3_grammar: code >= 43,
            spark_4_1_grammar: code < 42,
            spark_3_5_grammar: code < 40,
            table_constraints: code >= 41,
            qualified_temp_functions: code >= 42,
            // `'it''s'` is one literal with a quote from Spark 4.1; before, always two joined
            // literals.
            adjacent_quoted_literals: code < 41,
            stream_relations: code >= 41,
            ..self
        }
    }

    /// Options from Spark session configs; `conf` returns a config's value
    /// if it is set. Unset configs take Spark's defaults; the grammar is the default profile's
    /// (Spark 4.3: [`Self::spark_4_3`] is on; a session of an older profile turns it off).
    pub fn from_conf<'a>(conf: impl Fn(&str) -> Option<&'a str>) -> Self {
        let on = |key: &str, default: bool| {
            conf(key).map_or(default, |v| v.trim().eq_ignore_ascii_case("true"))
        };
        let ansi = on("spark.sql.ansi.enabled", true);
        Self {
            enforce_reserved_keywords: ansi && on("spark.sql.ansi.enforceReservedKeywords", false),
            double_quoted_identifiers: ansi && on("spark.sql.ansi.doubleQuotedIdentifiers", false),
            ansi_relation_precedence: ansi && on("spark.sql.ansi.relationPrecedence", false),
            legacy_setops_precedence: on("spark.sql.legacy.setopsPrecedence.enabled", false),
            escaped_string_literals: on("spark.sql.parser.escapedStringLiterals", false),
            legacy_bang_equals_not: on("spark.sql.legacy.bangEqualsNot", false),
            legacy_identifier_clause: on("spark.sql.legacy.identifierClause", false),
            legacy_interval: on("spark.sql.legacy.interval.enabled", false),
            adjacent_quoted_literals: false,
            consecutive_string_literals: on(
                "spark.sql.legacy.consecutiveStringLiterals.enabled",
                false,
            ),
            timestamp_ntz: conf("spark.sql.timestampType")
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("TIMESTAMP_NTZ")),
            max_buckets: conf("spark.sql.sources.bucketing.maxBuckets")
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|v| (1..=i32::MAX as u64).contains(v))
                .unwrap_or(DEFAULT_MAX_BUCKETS),
            single_character_pipe_operator: on(
                "spark.sql.parser.singleCharacterPipeOperator.enabled",
                true,
            ),
            case_sensitive: on("spark.sql.caseSensitive", false),
            view_schema_binding: on("spark.sql.legacy.viewSchemaBindingMode", true),
            quoted_regex_column_names: on("spark.sql.parser.quotedRegexColumnNames", false),
            having_without_group_by_as_where: on(
                "spark.sql.legacy.parser.havingWithoutGroupByAsWhere",
                false,
            ),
            schema_level_collations: on("spark.sql.collation.schemaLevel.enabled", false),
            spark_4_3: true,
            spark_3_5_grammar: false,
            table_constraints: true,
            timestamp_nanos_types: on("spark.sql.timestampNanosTypes.enabled", false),
            asof_join: on("spark.sql.join.asofJoin.enabled", false),
            time_travel_at_syntax: on("spark.sql.timeTravel.atSyntax.enabled", true),
            temporal_join: on("krishiv.experimental.streaming.temporalJoin.enabled", false),
            lookup_join: on("krishiv.experimental.streaming.lookupJoin.enabled", false),
            cross_join: on("spark.sql.crossJoin.enabled", true),
            operator_pipe_syntax: on("spark.sql.operatorPipeSyntaxEnabled", true),
            named_function_arguments: on("spark.sql.allowNamedFunctionArguments", true),
            spark_4_3_grammar: false,
            spark_4_1_grammar: false,
            qualified_temp_functions: true,
            delta_grammar: false,
            stream_relations: true,
        }
    }
}

/// Parses one query statement, optionally followed by `;`.
///
/// # Errors
/// A [`ParseError`] with Spark's error class: `PARSE_SYNTAX_ERROR`,
/// `PARSE_EMPTY_STATEMENT`, `UNCLOSED_BRACKETED_COMMENT`,
/// `INVALID_IDENTIFIER`, `FAILED_TO_PARSE_TOO_COMPLEX` or
/// `SYNTAX_DISCONTINUED.BANG_EQUALS_NOT`; and the errors Spark raises
/// after parsing, while it builds the plan (invalid literals and types,
/// duplicate CTE names, ...).
///
/// ```
/// use krishiv_sql::{parse_query, ParserOptions};
///
/// let e = parse_query("SELECT DATE '2020-02-30'", &ParserOptions::default()).unwrap_err();
/// assert_eq!(e.error.error_class().name(), "INVALID_TYPED_LITERAL");
/// ```
pub fn parse_query(sql: &str, options: &ParserOptions) -> Result<ast::Query, ParseError> {
    parser::parse_query(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses one statement, optionally followed by `;`: a query, `SET`,
/// `RESET`, `CREATE TEMPORARY VIEW`, `DROP VIEW`, `CREATE TABLE` (or
/// `CREATE TABLE ... LIKE`), `DROP TABLE`, `CREATE`/`DROP`
/// `DATABASE`|`SCHEMA`|`NAMESPACE`, `USE`, `ALTER TABLE`|`VIEW`|`NAMESPACE`,
/// `CREATE`/`DROP VIEW`, `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `TRUNCATE`,
/// `SHOW`, `DESCRIBE`, `CACHE`/`UNCACHE`/`CLEAR CACHE`, `REFRESH`,
/// `ANALYZE`, `MSCK`/`REPAIR`, `ADD`/`LIST`, or `EXPLAIN [EXTENDED |
/// FORMATTED | CODEGEN | COST]` of a statement.
/// Commands beyond queries parse to syntax trees and are validated;
/// there is no lowering for them.
///
/// ```
/// use krishiv_sql::ast::{ExplainMode, Statement};
/// use krishiv_sql::{parse_statement, ParserOptions};
///
/// let sql = "EXPLAIN EXTENDED SELECT a FROM t";
/// let Statement::Explain(e) = parse_statement(sql, &ParserOptions::default()).unwrap() else {
///     unreachable!()
/// };
/// assert_eq!(e.mode, ExplainMode::Extended);
/// assert!(matches!(*e.statement, Statement::Query(_)));
/// ```
///
/// # Errors
/// The errors of [`parse_query`], and `INVALID_STATEMENT_OR_CLAUSE` for
/// `EXPLAIN LOGICAL`, which Spark parses and then rejects.
pub fn parse_statement(sql: &str, options: &ParserOptions) -> Result<ast::Statement, ParseError> {
    parser::parse_statement(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses a multipart identifier, as Spark's
/// `CatalystSqlParser.parseMultipartIdentifier` does for `spark.table(name)`:
/// dots separate parts outside backquotes.
///
/// ```
/// use krishiv_sql::{parse_multipart_identifier, ParserOptions};
///
/// let d = ParserOptions::default();
/// let name = parse_multipart_identifier("db.`my.table`", &d).unwrap();
/// let parts: Vec<&str> = name.parts.iter().map(|p| p.value.as_str()).collect();
/// assert_eq!(parts, ["db", "my.table"]);
/// let e = parse_multipart_identifier("a..b", &d).unwrap_err();
/// assert_eq!(e.error.error_class().name(), "PARSE_SYNTAX_ERROR");
/// ```
///
/// # Errors
/// The syntax errors of [`parse_query`] (`PARSE_EMPTY_STATEMENT` for an
/// empty name).
pub fn parse_multipart_identifier(
    sql: &str,
    options: &ParserOptions,
) -> Result<ast::ObjectName, ParseError> {
    parser::parse_multipart_identifier(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses one named expression (`namedExpression`), as Spark's
/// `CatalystSqlParser.parseExpression` does for `F.expr`,
/// `df.selectExpr("...")` (once per argument string) and
/// `df.filter("...")`: one expression with an optional alias, then the end
/// of the input. The expression grammar is that of [`parse_query`] (spans,
/// the [`MAX_DEPTH`] recursion limit and error classes); a statement or
/// trailing tokens are a `PARSE_SYNTAX_ERROR`, as in Spark.
///
/// ```
/// use krishiv_sql::{ParserOptions, parse_named_expression};
///
/// let d = ParserOptions::default();
/// let item = parse_named_expression("a AS b", &d).unwrap();
/// assert!(item.alias.is_some());
/// let trailing = parse_named_expression("a, b", &d).unwrap_err();
/// assert_eq!(
///     trailing.error.to_string(),
///     "[PARSE_SYNTAX_ERROR] Syntax error at or near ','. SQLSTATE: 42601"
/// );
/// ```
///
/// # Errors
/// The syntax errors of [`parse_query`] (`PARSE_EMPTY_STATEMENT` for an
/// empty string), and the errors Spark raises after parsing (invalid
/// literals and types, ...) for the expression it sits in.
pub fn parse_named_expression(
    sql: &str,
    options: &ParserOptions,
) -> Result<ast::SelectItem, ParseError> {
    parser::parse_named_expression(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses a data type string, as Spark's `CatalystSqlParser.parseDataType`
/// does (`int`, `decimal(10, 2)`, `array<struct<a: int>>`), with the checks
/// Spark makes on the type it builds.
///
/// ```
/// use krishiv_sql::{parse_data_type, ParserOptions};
///
/// let d = ParserOptions::default();
/// assert_eq!(parse_data_type("ARRAY < INT >", &d).unwrap().to_string(), "array<int>");
/// let e = parse_data_type("a InvalidType", &d).unwrap_err();
/// assert_eq!(
///     e.error.to_string(),
///     "[PARSE_SYNTAX_ERROR] Syntax error at or near 'InvalidType': extra input 'InvalidType'. \
///      SQLSTATE: 42601"
/// );
/// ```
///
/// # Errors
/// The syntax errors of [`parse_query`], and `UNSUPPORTED_DATATYPE`,
/// `DATATYPE_MISSING_SIZE`, `INCOMPLETE_TYPE_DEFINITION.*`, the decimal
/// bound errors and `UNSUPPORTED_TIME_PRECISION` for a type Spark rejects
/// after parsing.
pub fn parse_data_type(
    sql: &str,
    options: &ParserOptions,
) -> Result<ast::DataTypeSpec, ParseError> {
    parser::parse_data_type(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses a table schema string, as Spark's
/// `CatalystSqlParser.parseTableSchema` does: `name type [NOT NULL]
/// [COMMENT '...']`, separated by commas.
///
/// # Errors
/// As for [`parse_data_type`], for the column list grammar.
pub fn parse_table_schema(
    sql: &str,
    options: &ParserOptions,
) -> Result<Vec<ast::StructField>, ParseError> {
    parser::parse_table_schema(sql, *options).map_err(|e| e.redacted_in(sql))
}

/// Parses a schema string as Spark's `DataType.fromDDL` does (the schema
/// argument of `from_json`, `from_csv` and `from_xml`): a data type, or else
/// a table schema, which becomes a `STRUCT` of its columns. When neither
/// parses, the error is the data type's.
///
/// ```
/// use krishiv_sql::{parse_ddl_type, ParserOptions};
///
/// let d = ParserOptions::default();
/// let t = parse_ddl_type("a int, b array<string>", &d).unwrap();
/// assert_eq!(t.to_string(), "struct<`a`:int,`b`:array<string>>");
/// assert_eq!(parse_ddl_type("map<string,int>", &d).unwrap().to_string(), "map<string,int>");
/// ```
///
/// # Errors
/// The error of [`parse_data_type`] when [`parse_table_schema`] fails too.
pub fn parse_ddl_type(sql: &str, options: &ParserOptions) -> Result<ast::DataTypeSpec, ParseError> {
    parse_data_type(sql, options).or_else(|e| {
        let columns = parse_table_schema(sql, options).map_err(|_| e)?;
        let start = columns.first().map_or(0, |c| c.span.start);
        let end = columns.last().map_or(sql.len(), |c| c.span.end);
        let nanos_types = columns.iter().any(|c| c.data_type.nanos_types);
        Ok(ast::DataTypeSpec {
            kind: ast::DataTypeKind::Struct(Some(columns)),
            collation: None,
            span: ast::Span::new(start, end),
            nanos_types,
        })
    })
}

#[cfg(test)]
#[cfg(feature = "lower")]
mod tests;
