// SPDX-License-Identifier: Apache-2.0
//! Whether an [`Analysis`] is a complete read: the check the read-only surfaces share (the MCP
//! server's analyze layer, design `P3-T063-analyze-api.md` §3.4; ON-E1's read-only sessions).

use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_plan::analyzer::Privilege;
use krishiv_sql::StatementClass;

use super::{Analysis, AnalysisWarning};
use crate::READ_ONLY_PRIVILEGES;

impl Analysis {
    /// Allows the analyzed statement only when it is a complete read: class `READ`, not
    /// [`Self::partial`], calling no model (ADR 0071: it spends money and
    /// sends data), needing no privilege outside [`READ_ONLY_PRIVILEGES`], and no user code ran
    /// at analysis ([`AnalysisWarning::UserCodeRanAtAnalysis`]; post hoc, the code has run).
    ///
    /// ```
    /// let s = krishiv_session::Session::new()?;
    /// let read = futures::executor::block_on(s.analyze("SELECT 1"))?;
    /// assert!(read.check_read_only().is_ok());
    /// let write = futures::executor::block_on(s.analyze("CREATE TABLE t (a INT)"))?;
    /// let e = write.check_read_only().unwrap_err();
    /// assert_eq!(e.error_class().name(), "KRISHIV_MCP_STATEMENT_NOT_ALLOWED");
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` naming why it is not a complete read.
    pub fn check_read_only(&self) -> Result<(), KrishivError> {
        // A statement of another class is refused below, by the name of its class.
        if self.calls_a_model && self.info.class == StatementClass::Read {
            return Err(KrishivMcpStatementNotAllowed {
                statement_class: "READ, but it calls a model (an ai_* function)".to_owned(),
            }
            .into());
        }
        read_only_parts(
            self.info.class,
            self.partial,
            self.info.securables.iter().map(|u| u.privilege),
            self.warnings
                .contains(&AnalysisWarning::UserCodeRanAtAnalysis),
        )
    }
}

/// [`Analysis::check_read_only`] over the parts of an analysis: its class, whether it is partial,
/// the privileges it needs, and whether user code ran at analysis.
fn read_only_parts(
    class: StatementClass,
    partial: bool,
    privileges: impl IntoIterator<Item = Privilege>,
    user_code_ran: bool,
) -> Result<(), KrishivError> {
    let refused = |why: &str| -> Result<(), KrishivError> {
        Err(KrishivMcpStatementNotAllowed {
            statement_class: why.to_owned(),
        }
        .into())
    };
    if class != StatementClass::Read {
        return refused(class.name());
    }
    if partial {
        return refused("READ, but its reads cannot be listed");
    }
    if let Some(p) = privileges
        .into_iter()
        .find(|p| !READ_ONLY_PRIVILEGES.contains(p))
    {
        return refused(&format!("READ, but it needs {p}"));
    }
    if user_code_ran {
        return refused("READ, but it runs user code at analysis");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::Privilege;
    use krishiv_sql::StatementClass;

    use super::read_only_parts;

    /// A write that calls a model is refused as a write, not as a read.
    #[test]
    fn a_write_that_calls_a_model_is_refused_by_its_class() {
        let s = crate::Session::new().unwrap();
        futures::executor::block_on(s.sql("CREATE TABLE t (a STRING) USING parquet")).unwrap();
        let sql = "INSERT INTO t SELECT ai_complete('hello', 'm')";
        let analysis = futures::executor::block_on(s.analyze(sql)).unwrap();
        assert!(analysis.calls_a_model);
        let e = analysis.check_read_only().unwrap_err().to_string();
        assert!(e.contains("WRITE") && !e.contains("calls a model"), "{e}");
    }

    /// Refuses `Monitor` and `Usage` (others' `system.*` rows, sending code the server runs), and
    /// anything that is not a complete read; allows `Select` and `Browse`. A unit test: no SQL
    /// statement asks `Monitor` or `Usage` at `authorize()` today (see the MCP integration test
    /// `monitor_and_usage_through_the_tool_path`).
    #[test]
    fn refuses_monitor_usage_and_incomplete_reads() {
        let read = StatementClass::Read;
        assert!(
            read_only_parts(read, false, [Privilege::Select, Privilege::Browse], false).is_ok()
        );
        for p in [
            Privilege::Monitor,
            Privilege::Usage,
            Privilege::Modify,
            Privilege::Manage,
        ] {
            let e = read_only_parts(read, false, [Privilege::Select, p], false).unwrap_err();
            assert_eq!(e.error_class().name(), "KRISHIV_MCP_STATEMENT_NOT_ALLOWED");
            assert!(e.to_string().contains(&p.to_string()), "{e}");
        }
        let e = read_only_parts(read, true, [], false).unwrap_err();
        assert!(e.to_string().contains("cannot be listed"), "{e}");
        let e = read_only_parts(read, false, [], true).unwrap_err();
        assert!(e.to_string().contains("user code"), "{e}");
        let e = read_only_parts(StatementClass::Write, false, [], false).unwrap_err();
        assert!(e.to_string().contains("WRITE"), "{e}");
    }
}
