// SPDX-License-Identifier: Apache-2.0
//! The read-only gate (ADR 0025, design `P2-T095` section 2.3, `P3-T063-analyze-api.md` §3.4), four
//! layers:
//! 1. the statement must parse as exactly one statement of class `Read` ([`check_read`]: sync and
//!    session-free, before the call queues);
//! 2. its analysis, in the call's session, must be a complete read ([`check_analysis`], krishiv-session's
//!    `Analysis::check_read_only`): class `READ`,
//!    not `partial`, and needing no privilege outside [`READ_ONLY_PRIVILEGES`](krishiv_session::READ_ONLY_PRIVILEGES). It also refuses an
//!    analysis that reports user code ran (`USER_CODE_RAN_AT_ANALYSIS`, a Python UDTF's `analyze`), but
//!    only after that analysis: the check is post hoc. Today no user code can run there only because
//!    nothing sets that warning yet (PR-48b) and an MCP session has no Python UDF runtime and no way
//!    to register a Python function (`CREATE FUNCTION` is not a read, so layer 1 refuses it);
//!    `tools::udf_runtime_tests::child_sessions_have_no_python_udf_runtime` pins the second fact. When PR-48b lands,
//!    the refusal has to move before the analysis (follow-up, design §3.4);
//! 3. the call's session denies every privilege but `Select` and `Browse` through the normal access
//!    path ([`SetupLock`]), which also closes the gap between the analysis and the run (a catalog or
//!    policy change between the two);
//! 4. the read tools never get a session that may write. The one write tool (`run_write`, HTTP only, off
//!    by default) has sessions of its own and its own gate: [`check_write`] and [`check_write_analysis`].
//!
//! Cost of layer 2: the statement is analyzed twice per call (once here, once when it runs), so a
//! denied read is also audited twice (`krishiv::audit`); acceptable at MCP's rate of one running query.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::{KrishivError, KrishivMcpStatementNotAllowed};
use krishiv_session::{
    AccessDecision, AccessPolicy, AnalysisWarning, BoxFuture, PolicyVersion, Principal, Privilege,
    ReadOnlyPolicy, Securable, Session, StatementClass,
};
use krishiv_sql::ParserOptions;
use krishiv_sql::ast::Statement;

/// Parses `sql` as exactly one statement and allows it only when it is a
/// read (`EXPLAIN ANALYZE` of a write is a write).
///
/// # Errors
/// The parse error, or `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` naming the class.
pub fn check_read(sql: &str) -> Result<(), KrishivError> {
    let spark = ParserOptions::default();
    // Whether the call's session reads delta-spark's statements is known only once it is built, and one
    // text can be a Delta read there and a Spark write (or the reverse; their comments differ). So a
    // text is let through only when every grammar that reads it calls it a read.
    let delta = ParserOptions {
        delta_grammar: true,
        ..spark
    };
    let statement = krishiv_sql::parse_statement(sql, &delta).map_err(|e| e.error)?;
    allow_read(&statement, &delta)?;
    // The text of `EXECUTE IMMEDIATE` is read again under the grammar asked about, so both ask.
    if let Ok(statement) = krishiv_sql::parse_statement(sql, &spark) {
        allow_read(&statement, &spark)?;
    }
    Ok(())
}

/// Allows a statement of class `Read`.
fn allow_read(statement: &Statement, options: &ParserOptions) -> Result<(), KrishivError> {
    match krishiv_sql::classify_with(statement, options) {
        StatementClass::Read => Ok(()),
        class => Err(KrishivMcpStatementNotAllowed {
            statement_class: class.name().to_owned(),
        }
        .into()),
    }
}

/// Analyzes `sql` in `session` and allows it only when the analysis is a complete read (layer 2 of the
/// module doc). Async and bound to the session: it runs after the call's session is built.
///
/// # Errors
/// The analysis error (a denied read is `KRISHIV_INSUFFICIENT_PERMISSIONS`, as on a run), or
/// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` naming why.
pub async fn check_analysis(session: &Session, sql: &str) -> Result<(), KrishivError> {
    session.analyze(sql).await?.check_read_only()
}

/// Whether `sql` is exactly one statement that `run_write` takes: `INSERT INTO` one table, or
/// `CREATE TABLE ... AS SELECT` of a new managed table. What replaces data or a table (`OVERWRITE`,
/// `REPLACE WHERE`, `OR REPLACE`), changes the target's columns or names a location is not one.
///
/// # Errors
/// The parse error.
pub fn check_write(sql: &str) -> Result<bool, KrishivError> {
    let statement =
        krishiv_sql::parse_statement(sql, &ParserOptions::default()).map_err(|e| e.error)?;
    Ok(match &statement {
        Statement::Insert(i) => {
            i.source.is_none()
                && matches!(&*i.clauses, [c] if !c.overwrite
                    && !c.with_schema_evolution
                    && c.replace_where.is_none()
                    && c.replace_on.is_none()
                    && c.replace_using.is_none())
        }
        Statement::CreateTable(t) => {
            t.as_query.is_some()
                && t.location.is_none()
                && !(t.or_replace || t.replace_only || t.temporary || t.external)
        }
        _ => false,
    })
}

/// Whether the analysis of `sql` in `session`, the write session of the call, is complete, is of a write
/// and ran no user code. Privileges are checked when the statement runs.
///
/// # Errors
/// The analysis error.
pub async fn check_write_analysis(session: &Session, sql: &str) -> Result<bool, KrishivError> {
    let analysis = session.analyze(sql).await?;
    Ok(matches!(
        analysis.info.class,
        StatementClass::Write | StatementClass::Ddl
    ) && !analysis.partial
        && !analysis
            .warnings
            .contains(&AnalysisWarning::UserCodeRanAtAnalysis))
}

/// `inner` while a session is being set up (its `--data` views are
/// registered), read-only once [`SetupLock::lock`] is called.
pub struct SetupLock {
    locked: AtomicBool,
    inner: Arc<dyn AccessPolicy>,
    read_only: ReadOnlyPolicy,
}

impl std::fmt::Debug for SetupLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SetupLock")
            .field("locked", &self.locked.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl SetupLock {
    /// Open over `inner` (path and other checks); read-only after `lock`.
    #[must_use]
    pub fn new(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            locked: AtomicBool::new(false),
            read_only: ReadOnlyPolicy::new(Arc::clone(&inner)),
            inner,
        }
    }

    /// The policy asked now: `inner` until [`Self::lock`], then the read-only one over it.
    fn active(&self) -> &dyn AccessPolicy {
        if self.locked.load(Ordering::Acquire) {
            &self.read_only
        } else {
            &*self.inner
        }
    }

    /// From now on only [`READ_ONLY_PRIVILEGES`](krishiv_session::READ_ONLY_PRIVILEGES) are allowed.
    pub fn lock(&self) {
        self.locked.store(true, Ordering::Release);
    }
}

impl AccessPolicy for SetupLock {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        self.active().check(principal, securable, privilege)
    }

    // The rest is forwarded to the policy `check` asks, as the trait asks of a wrapper (G6
    // review n4): without it a column-level or remote `inner` is asked table-level questions,
    // one at a time, and its refusals are counted under the default label.
    fn column_level(&self) -> bool {
        self.active().column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        self.active().denied(principal, securable, privilege);
    }

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.active().prefetch(principal, items)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.active().decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.active().refusal_label()
    }
}

/// Whether the process runs as uid 0 (Linux; elsewhere `false`).
#[must_use]
pub fn is_root() -> bool {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("Uid:").map(str::to_owned))
        })
        .is_some_and(|uids| uids.split_whitespace().next() == Some("0"))
}

#[cfg(test)]
mod tests {
    use krishiv_session::Privilege;

    /// The gate parses with the default profile's grammar (Spark 4.3): a `TIME(9)` cast is a read,
    /// not a parse error (R3 review finding 12).
    #[test]
    fn the_gate_reads_the_default_profiles_grammar() {
        assert!(super::check_read("SELECT CAST(c AS TIME(9)) FROM t").is_ok());
        assert!(super::check_read("SELECT CAST(c AS TIMESTAMP_NTZ(6)) FROM t").is_ok());
    }

    /// delta-spark's statements: the history and the detail are reads, `VACUUM` is a write, also where
    /// a nested comment hides either statement from one of the two grammars.
    #[test]
    fn the_gate_reads_both_grammars() {
        for sql in [
            "DESCRIBE HISTORY t LIMIT 5",
            "DESC DETAIL '/tmp/t'",
            "SELECT 1",
        ] {
            assert!(super::check_read(sql).is_ok(), "{sql}");
        }
        for sql in [
            "VACUUM t DRY RUN",
            "/* /* */ VACUUM t --*/ SELECT 1",
            "/* /* */ DESC DETAIL t --*/ DROP TABLE t",
            "EXECUTE IMMEDIATE '/* /* */ VACUUM t -- */ SELECT 1'",
        ] {
            let e = super::check_read(sql).unwrap_err();
            assert_eq!(
                e.error_class().name(),
                "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
                "{sql}"
            );
        }
    }

    /// G6 review n4: the lock forwards the trait's other methods, before and after `lock`.
    #[test]
    fn the_setup_lock_forwards_to_the_policy_it_asks() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use futures::future::BoxFuture;
        use krishiv_common::error::KrishivError;
        use krishiv_plan::analyzer::{
            AccessDecision, AccessPolicy, PolicyVersion, Principal, PrincipalKind, Securable,
        };

        use super::SetupLock;

        #[derive(Default)]
        struct Remote {
            prefetched: AtomicUsize,
            told: AtomicUsize,
        }
        impl AccessPolicy for Remote {
            fn version(&self) -> PolicyVersion {
                PolicyVersion(3)
            }
            fn check<'a>(
                &'a self,
                _: &'a Principal,
                _: &'a Securable,
                _: Privilege,
            ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
                Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
            }
            fn column_level(&self) -> bool {
                true
            }
            fn denied(&self, _: &Principal, _: &Securable, _: Privilege) {
                self.told.fetch_add(1, Ordering::Relaxed);
            }
            fn prefetch<'a>(
                &'a self,
                _: &'a Principal,
                _: &'a [(Securable, Privilege)],
            ) -> BoxFuture<'a, ()> {
                self.prefetched.fetch_add(1, Ordering::Relaxed);
                Box::pin(std::future::ready(()))
            }
            fn decides(&self, securable: &Securable) -> bool {
                !matches!(securable, Securable::System(_))
            }
            fn refusal_label(&self) -> Option<&'static str> {
                Some("external")
            }
        }

        let remote = Arc::new(Remote::default());
        let lock = SetupLock::new(Arc::clone(&remote) as Arc<dyn AccessPolicy>);
        let ana = Principal::new("ana", PrincipalKind::User);
        let system = Securable::System("cluster".to_owned());
        for locked in [false, true] {
            if locked {
                lock.lock();
            }
            assert!(lock.column_level(), "locked: {locked}");
            assert!(!lock.decides(&system), "locked: {locked}");
            assert_eq!(lock.refusal_label(), Some("external"));
            futures::executor::block_on(lock.prefetch(&ana, &[]));
            lock.denied(&ana, &system, Privilege::Select);
        }
        assert_eq!(remote.prefetched.load(Ordering::Relaxed), 2);
        assert_eq!(remote.told.load(Ordering::Relaxed), 2);
    }
}
