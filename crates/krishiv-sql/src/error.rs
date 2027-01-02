// SPDX-License-Identifier: Apache-2.0
//! Parse errors: a Spark error class from the registry plus the source span
//! it refers to (Spark's query context).
//!
//! | Situation | Error class |
//! |---|---|
//! | unexpected token or end of input | `PARSE_SYNTAX_ERROR` |
//! | only whitespace | `PARSE_EMPTY_STATEMENT` |
//! | `/*` without `*/` | `UNCLOSED_BRACKETED_COMMENT` |
//! | unquoted identifier with non-ASCII characters, or `a-b` as a name | `INVALID_IDENTIFIER` |
//! | nesting deeper than [`crate::MAX_DEPTH`] (span: the whole statement) | `FAILED_TO_PARSE_TOO_COMPLEX` |
//! | `!` for `NOT` in `a ! IN (...)` and similar | `SYNTAX_DISCONTINUED.BANG_EQUALS_NOT` |
//! | `EXPLAIN LOGICAL` | `INVALID_STATEMENT_OR_CLAUSE` |
//!
//! A syntax error never echoes the text of a string literal (it may be a
//! secret): the token is described instead. An error at a secret that is
//! not a string (an unquoted password value) has its parameters redacted.

use krishiv_common::error::{
    CreateViewWithIfNotExistsAndReplace, FailedToParseTooComplex, IdentifierTooManyNameParts,
    InvalidIdentifier, InvalidResetCommandFormat, InvalidSetSyntax, InvalidSqlPathSchemaReference,
    InvalidSqlSyntaxCreateRoutineWithIfNotExistsAndReplace,
    InvalidSqlSyntaxCreateTempFuncWithDatabase, InvalidSqlSyntaxCreateTempFuncWithIfNotExists,
    InvalidSqlSyntaxMultiPartName, InvalidStatementOrClause, InvalidTempObjQualifier, KrishivError,
    KrishivJvmFunctionUnsupported, KrishivUnsupportedFeature, LegacyErrorTemp0034,
    LegacyErrorTemp0035, LegacyErrorTemp0045, LegacyErrorTemp0053, ParseEmptyStatement,
    ParseSyntaxError, SyntaxDiscontinuedBangEqualsNot, TempViewNameTooManyNameParts,
    UnclosedBracketedComment,
};

use crate::ast::Span;

/// The `ParseException` suffix for `error` over the (redacted) text `sql`
/// (`""` when `error` is not what parsing `sql` raises): Spark shows a
/// parse error as its `ParseException` does: ` (line N, pos M)` (0-based
/// position) after the message, then the complete command with a `-` padded
/// `^^^` marker under the offending line, not
/// with a query-context summary (Spark's golden `PARSE_*` entries carry no
/// `queryContext`). Both user surfaces (the `krishiv sql` command and the
/// text of Python exceptions from `spark.sql`) use this for parse errors
/// and [`krishiv_common::error::render_with_context`] otherwise, so the two
/// agree and match PySpark.
///
/// The statement is parsed again here to recover the span, also when it is
/// empty (a syntax error at the end of the input), which a query context
/// does not show. The suffix is `""` unless re-parsing `sql` raises the
/// same error class, so every parser error class (including
/// `FAILED_TO_PARSE_TOO_COMPLEX`, whose span is the whole statement) takes
/// this layout without a class-prefix list to maintain. `line_offset` is
/// the number of input lines before `sql` (a multi-statement input counts
/// lines from its start on every surface).
#[must_use]
pub fn parse_exception_suffix(sql: &str, line_offset: usize, error: &KrishivError) -> String {
    let Err(parse) = crate::parse_statement(sql, &crate::ParserOptions::default()) else {
        return String::new();
    };
    if parse.error.error_class() != error.error_class() {
        return String::new();
    };
    let start = parse.span.start.min(sql.len());
    let before = &sql[..sql.floor_char_boundary(start)];
    let in_sql_line = before.matches('\n').count() + 1;
    let line_no = line_offset + in_sql_line;
    let line_start = before.rfind('\n').map_or(0, |i| i + 1);
    let col = before[line_start..].chars().count();
    // Spark's layout: the position after the message, then the complete
    // command with a `-` padded `^^^` marker under the offending line.
    let mut out = format!(" (line {line_no}, pos {col})\n\n== SQL ==\n");
    for (i, line) in sql.split('\n').enumerate() {
        out.push_str(line);
        out.push('\n');
        if i + 1 == in_sql_line {
            out.push_str(&"-".repeat(col));
            out.push_str("^^^\n");
        }
    }
    out
}

/// A statement Spark's parser would reject.
#[derive(Debug, Clone, Eq, thiserror::Error)]
#[error("{error}")]
pub struct ParseError {
    /// The error, with Spark's class, SQLSTATE and message parameters.
    pub error: KrishivError,
    /// The source text the error refers to (empty at the end of input).
    pub span: Span,
}

impl PartialEq for ParseError {
    /// The error and its position (unlike [`Span`] equality alone).
    fn eq(&self, other: &Self) -> bool {
        self.error == other.error && self.span.range() == other.span.range()
    }
}

impl ParseError {
    /// This error with its message parameters redacted when its span
    /// touches a secret of `sql` (a token at a password echoes it).
    #[must_use]
    pub(crate) fn redacted_in(self, sql: &str) -> Self {
        let (start, end) = (self.span.start, self.span.end.max(self.span.start + 1));
        let secret = crate::redact::secret_ranges(sql)
            .iter()
            .any(|r| r.start < end && start < r.end);
        if secret {
            Self {
                error: self.error.redacted(),
                ..self
            }
        } else {
            self
        }
    }
}

impl From<ParseError> for KrishivError {
    fn from(e: ParseError) -> Self {
        e.error
    }
}

/// `error` at `span`.
pub(crate) fn at_error(error: impl Into<KrishivError>, span: Span) -> ParseError {
    at(error, span)
}

pub(crate) fn at(error: impl Into<KrishivError>, span: Span) -> ParseError {
    ParseError {
        error: error.into(),
        span,
    }
}

/// `PARSE_SYNTAX_ERROR` at `found` (a token as Spark displays it, or
/// `end of input`) with `hint` (empty, or `: missing ')'`).
pub(crate) fn syntax_error(found: String, hint: String, span: Span) -> ParseError {
    at(ParseSyntaxError { error: found, hint }, span)
}

pub(crate) fn unclosed_comment(span: Span) -> ParseError {
    at(UnclosedBracketedComment {}, span)
}

pub(crate) fn empty_statement(span: Span) -> ParseError {
    at(ParseEmptyStatement {}, span)
}

pub(crate) fn invalid_identifier(ident: &str, span: Span) -> ParseError {
    at(
        InvalidIdentifier {
            ident: ident.to_owned(),
        },
        span,
    )
}

/// `TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS`: a temporary view named with a database before Spark 4.2.
pub(crate) fn temp_view_name_too_many_name_parts(actual_name: String, span: Span) -> ParseError {
    at(TempViewNameTooManyNameParts { actual_name }, span)
}

/// `IDENTIFIER_TOO_MANY_NAME_PARTS`: an identifier literal naming more than
/// `limit` parts.
pub(crate) fn identifier_too_many_name_parts(
    identifier: String,
    limit: usize,
    span: Span,
) -> ParseError {
    at(
        IdentifierTooManyNameParts {
            identifier,
            limit: limit.to_string(),
        },
        span,
    )
}

pub(crate) fn too_complex(span: Span) -> ParseError {
    at(FailedToParseTooComplex {}, span)
}

pub(crate) fn bang_equals_not(span: Span) -> ParseError {
    at(
        SyntaxDiscontinuedBangEqualsNot {
            clause: "!".to_owned(),
        },
        span,
    )
}

/// `INVALID_STATEMENT_OR_CLAUSE` for `operation` (e.g. `EXPLAIN LOGICAL`).
pub(crate) fn invalid_statement(operation: &str, span: Span) -> ParseError {
    at(
        InvalidStatementOrClause {
            operation: operation.to_owned(),
        },
        span,
    )
}

/// `INVALID_SET_SYNTAX`: a `SET` that is not `SET`, `SET -v`, `SET key`
/// or `SET key = value` with a plain key.
pub(crate) fn invalid_set_syntax(span: Span) -> ParseError {
    at(InvalidSetSyntax {}, span)
}

/// `INVALID_SQL_PATH_SCHEMA_REFERENCE`: a `SET PATH` schema with one part.
pub(crate) fn invalid_sql_path_schema_reference(qualified_name: &str, span: Span) -> ParseError {
    at(
        InvalidSqlPathSchemaReference {
            qualified_name: qualified_name.to_owned(),
        },
        span,
    )
}

/// `INVALID_RESET_COMMAND_FORMAT`: a `RESET` that is not `RESET` or
/// `RESET key` with a plain key.
pub(crate) fn invalid_reset_command_format(span: Span) -> ParseError {
    at(InvalidResetCommandFormat {}, span)
}

/// `_LEGACY_ERROR_TEMP_0053`: `IF NOT EXISTS` on a temporary view.
pub(crate) fn temp_view_if_not_exists(span: Span) -> ParseError {
    at(LegacyErrorTemp0053 {}, span)
}

/// `CREATE_VIEW_WITH_IF_NOT_EXISTS_AND_REPLACE`: `OR REPLACE` with
/// `IF NOT EXISTS` on a temporary view.
pub(crate) fn create_view_with_if_not_exists_and_replace(
    view_name: String,
    span: Span,
) -> ParseError {
    at(CreateViewWithIfNotExistsAndReplace { view_name }, span)
}

/// `INVALID_TEMP_OBJ_QUALIFIER`: a qualified temporary view name.
pub(crate) fn invalid_temp_obj_qualifier(
    object_type: &str,
    object_name: String,
    qualifier: String,
    span: Span,
) -> ParseError {
    at(
        InvalidTempObjQualifier {
            object_type: object_type.to_owned(),
            object_name,
            qualifier,
        },
        span,
    )
}

/// `KRISHIV_JVM_FUNCTION_UNSUPPORTED` for a function implemented by a JVM class, with the
/// replacement the migration table knows (`jvm_udf::hint`). The class text is used to pick the
/// hint only: a string literal is never echoed in an error.
pub(crate) fn unsupported_function_class(
    function: String,
    class_name: &str,
    span: Span,
) -> ParseError {
    let hint = crate::parser::jvm_udf::hint(&function, class_name);
    at(KrishivJvmFunctionUnsupported { function, hint }, span)
}

/// `KRISHIV_UNSUPPORTED_FEATURE` for `feature`.
pub(crate) fn unsupported(feature: &str, span: Span) -> ParseError {
    at(
        KrishivUnsupportedFeature {
            feature: feature.to_owned(),
        },
        span,
    )
}

/// `KRISHIV_UNSUPPORTED_FEATURE` for a streaming construct of Spark's SQL grammar.
pub(crate) fn streaming_sql(feature: &str, span: Span) -> ParseError {
    unsupported(&format!("{feature} in SQL"), span)
}

/// `KRISHIV_UNSUPPORTED_FEATURE` for `EXPLAIN FORMAT JSON PHYSICAL`, reserved
/// for a JSON plan tree.
pub(crate) fn explain_json_physical(span: Span) -> ParseError {
    at(
        KrishivUnsupportedFeature {
            feature: "EXPLAIN FORMAT JSON PHYSICAL (reserved for a JSON physical plan)".to_owned(),
        },
        span,
    )
}

/// `_LEGACY_ERROR_TEMP_0045`: `SET TIME ZONE` followed by neither a zone
/// nor an interval.
pub(crate) fn invalid_time_zone_displacement(span: Span) -> ParseError {
    at(LegacyErrorTemp0045 {}, span)
}

/// `_LEGACY_ERROR_TEMP_0034`: `operation` is not supported in the Hive-style `command`; `hint`
/// names what to run instead, if anything does.
pub(crate) fn legacy_error_temp_0034(
    operation: &str,
    command: &str,
    hint: Option<&str>,
    span: Span,
) -> ParseError {
    at(
        LegacyErrorTemp0034 {
            operation: operation.to_owned(),
            command: command.to_owned(),
            msg: hint.map(|h| format!(", {h}")).unwrap_or_default(),
        },
        span,
    )
}

/// `_LEGACY_ERROR_TEMP_0035`: a bare `ALTER TABLE ... CHANGE column`
/// (Spark's message names what the change needs).
pub(crate) fn legacy_error_temp_0035(message: String, span: Span) -> ParseError {
    at(LegacyErrorTemp0035 { message }, span)
}

/// `MULTIPLE_TIME_TRAVEL_SPEC`: an `@` suffix together with a time travel clause.
pub(crate) fn multiple_time_travel_spec(span: Span) -> ParseError {
    at(krishiv_common::error::MultipleTimeTravelSpec {}, span)
}

/// `INVALID_SQL_SYNTAX.COMMENT_ON_COLUMN_INCORRECT_IDENTIFIER`: `COMMENT ON COLUMN` with a bare name.
pub(crate) fn comment_on_column_incorrect_identifier(span: Span) -> ParseError {
    at(
        krishiv_common::error::InvalidSqlSyntaxCommentOnColumnIncorrectIdentifier {},
        span,
    )
}

/// `INVALID_TIME_TRAVEL_TIMESTAMP_FORMAT`: an `@` timestamp that is not `yyyyMMddHHmmssSSS`.
pub(crate) fn invalid_time_travel_timestamp_format(timestamp: String, span: Span) -> ParseError {
    at(
        krishiv_common::error::InvalidTimeTravelTimestampFormat {
            timestamp,
            format: "yyyyMMddHHmmssSSS".to_owned(),
        },
        span,
    )
}

/// `UNSUPPORTED_FEATURE.TIME_TRAVEL_AT_SYNTAX`: the `@` suffix with its config off.
pub(crate) fn time_travel_at_syntax(span: Span) -> ParseError {
    at(
        krishiv_common::error::UnsupportedFeatureTimeTravelAtSyntax {
            config: "\"spark.sql.timeTravel.atSyntax.enabled\"".to_owned(),
        },
        span,
    )
}

/// `INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE`: a temporary
/// function named with a database.
pub(crate) fn create_temp_func_with_database(database: String, span: Span) -> ParseError {
    at(
        InvalidSqlSyntaxCreateTempFuncWithDatabase { database },
        span,
    )
}

/// `INVALID_SQL_SYNTAX.MULTI_PART_NAME`: `statement` takes a one-part name.
pub(crate) fn multi_part_name(statement: &str, name: String, span: Span) -> ParseError {
    at(
        InvalidSqlSyntaxMultiPartName {
            statement: statement.to_owned(),
            name,
        },
        span,
    )
}

/// `INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS`.
pub(crate) fn create_temp_func_with_if_not_exists(span: Span) -> ParseError {
    at(InvalidSqlSyntaxCreateTempFuncWithIfNotExists {}, span)
}

/// `INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE`.
pub(crate) fn create_routine_with_if_not_exists_and_replace(span: Span) -> ParseError {
    at(
        InvalidSqlSyntaxCreateRoutineWithIfNotExistsAndReplace {},
        span,
    )
}
