// SPDX-License-Identifier: Apache-2.0
//! The check a statement passes before a tool runs it (ADR 0025): exactly one statement, a read by
//! its parsed form, and a complete read by its analysis in the session it will run in.
//!
//! The session is a read-only copy, so its access policy refuses a change as well. This check comes
//! first because it names the reason, and because it refuses what no policy question covers.

use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_session::{Session, StatementClass};
use krishiv_sql::ast::{DeltaCommand, DescribeKind, ExplainMode, ShowKind, Statement};

/// A refusal of a statement that is a read but not one for these tools, with its one audit record
/// (ADR 0071 point 3). The record carries the session's own refusal of the class, not `why`.
pub(crate) fn refused(session: &Session, why: &str) -> KrishivError {
    let _recorded = session.refuse_read_only(StatementClass::Read);
    KrishivMcpStatementNotAllowed {
        statement_class: why.to_owned(),
    }
    .into()
}

/// Parses `sql` as exactly one read of a kind on a fixed list (ADR 0071): a query, `SHOW`,
/// `DESCRIBE`, or an `EXPLAIN` of one of them; `EXPLAIN ANALYZE` runs its statement, so only of a
/// query, which has an estimate. A kind the parser learns later is refused until it is added here.
///
/// `EXECUTE IMMEDIATE` and scripts are refused even when all they do is read: their scan has no
/// estimate, so a large one would pass the cost gate unseen. The model can send the query itself.
///
/// It is parsed with the options `session` will run it with, so both see the same statement. A text
/// that does not parse is no refusal of access and leaves no audit record.
pub(crate) fn parse_read(session: &Session, sql: &str) -> Result<Statement, KrishivError> {
    let statement =
        krishiv_sql::parse_statement(sql, &session.parser_options()).map_err(|e| e.error)?;
    let class = krishiv_sql::classify(&statement);
    if class != StatementClass::Read {
        return Err(session.refuse_read_only(class));
    }
    let (inner, runs) = match &statement {
        Statement::Explain(e) => (&*e.statement, e.mode == ExplainMode::Analyze),
        other => (other, false),
    };
    match inner {
        Statement::Query(_) => Ok(statement),
        other if shows_properties(other) => Err(refused(
            session,
            "READ, but it shows table properties and options, which can hold secrets; use describe_table",
        )),
        Statement::Show(_) | Statement::Describe(_) if !runs => Ok(statement),
        Statement::ExecuteImmediate(_) => Err(refused(
            session,
            "READ, but EXECUTE IMMEDIATE has no cost estimate; send the query itself",
        )),
        Statement::Script(_) => Err(refused(
            session,
            "READ, but a script has no cost estimate; send its queries one at a time",
        )),
        _ => Err(refused(
            session,
            "READ, but not a kind these tools run; send a query, SHOW, DESCRIBE or EXPLAIN",
        )),
    }
}

/// Whether `statement` prints the properties or options of a table or a namespace. Their values are
/// free text, and the redaction of `SHOW` and `DESCRIBE` goes by the key's name alone: a password
/// under a plain key would reach the model. Delta's history repeats the properties it set, and its detail lists them.
fn shows_properties(statement: &Statement) -> bool {
    match statement {
        Statement::Show(show) => matches!(
            show.kind,
            ShowKind::TblProperties { .. }
                | ShowKind::CreateTable { .. }
                | ShowKind::TableExtended { .. }
        ),
        Statement::Describe(describe) => match &describe.kind {
            DescribeKind::Table { mode, as_json, .. } => mode.is_some() || *as_json,
            DescribeKind::Namespace { extended, .. } => *extended,
            _ => false,
        },
        Statement::DeltaCommand(command) => matches!(
            command,
            DeltaCommand::DescribeHistory { .. } | DeltaCommand::DescribeDetail { .. }
        ),
        _ => false,
    }
}

/// [`parse_read`] for the `explain` tool, which adds `EXPLAIN` itself: an `EXPLAIN ANALYZE` inside
/// would run the query, and that tool has no cost gate.
pub(crate) fn parse_explainable(session: &Session, sql: &str) -> Result<(), KrishivError> {
    match parse_read(session, sql)? {
        Statement::Explain(_) => Err(refused(
            session,
            "EXPLAIN; send the statement without EXPLAIN to this tool",
        )),
        _ => Ok(()),
    }
}

/// Analyzes `sql` in `session`: a complete read, with every table it reads known and allowed.
pub(crate) async fn check_analysis(session: &Session, sql: &str) -> Result<(), KrishivError> {
    let analysis = session.analyze(sql).await?;
    // The analysis has recorded what the access policy refused; this last check has no record yet.
    analysis.check_read_only().inspect_err(|_| {
        let _recorded = session.refuse_read_only(analysis.info.class);
    })
}

#[cfg(test)]
mod tests {
    use krishiv_sql::{ParserOptions, parse_statement};

    use super::shows_properties;

    #[test]
    fn deltas_history_and_detail_show_properties() {
        let options = ParserOptions {
            delta_grammar: true,
            ..ParserOptions::default()
        };
        for sql in ["DESCRIBE HISTORY kept", "DESC DETAIL kept"] {
            let statement = parse_statement(sql, &options).unwrap();
            assert!(shows_properties(&statement), "{sql}");
        }
    }
}
