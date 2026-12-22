// SPDX-License-Identifier: Apache-2.0
//! The check a statement passes before a tool runs it (ADR 0025): exactly one statement, a read by
//! its parsed form, and a complete read by its analysis in the session it will run in.
//!
//! The session is a read-only copy, so its access policy refuses a change as well. This check comes
//! first because it names the reason, and because it refuses what no policy question covers.

use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_session::{Session, StatementClass};
use krishiv_sql::ParserOptions;
use krishiv_sql::ast::{ExplainMode, Statement};

fn refused(why: &str) -> KrishivError {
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
pub(crate) fn parse_read(sql: &str) -> Result<Statement, KrishivError> {
    let statement =
        krishiv_sql::parse_statement(sql, &ParserOptions::default()).map_err(|e| e.error)?;
    let class = krishiv_sql::classify(&statement);
    if class != StatementClass::Read {
        return Err(refused(class.name()));
    }
    let (inner, runs) = match &statement {
        Statement::Explain(e) => (&*e.statement, e.mode == ExplainMode::Analyze),
        other => (other, false),
    };
    match inner {
        Statement::Query(_) => Ok(statement),
        Statement::Show(_) | Statement::Describe(_) if !runs => Ok(statement),
        Statement::ExecuteImmediate(_) => Err(refused(
            "READ, but EXECUTE IMMEDIATE has no cost estimate; send the query itself",
        )),
        Statement::Script(_) => Err(refused(
            "READ, but a script has no cost estimate; send its queries one at a time",
        )),
        _ => Err(refused(
            "READ, but not a kind these tools run; send a query, SHOW, DESCRIBE or EXPLAIN",
        )),
    }
}

/// [`parse_read`] for the `explain` tool, which adds `EXPLAIN` itself: an `EXPLAIN ANALYZE` inside
/// would run the query, and that tool has no cost gate.
pub(crate) fn parse_explainable(sql: &str) -> Result<(), KrishivError> {
    match parse_read(sql)? {
        Statement::Explain(_) => Err(refused(
            "EXPLAIN; send the statement without EXPLAIN to this tool",
        )),
        _ => Ok(()),
    }
}

/// Analyzes `sql` in `session`: a complete read, with every table it reads known and allowed.
pub(crate) async fn check_analysis(session: &Session, sql: &str) -> Result<(), KrishivError> {
    session.analyze(sql).await?.check_read_only()
}
