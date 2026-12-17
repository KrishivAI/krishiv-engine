// SPDX-License-Identifier: Apache-2.0
//! The no-paths session mode's own rules (WR-1): which statement classes it runs, its refusal
//! error, how its policy decides a question and which managed directories it expects.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AccessPolicy, Privilege, Securable};
use krishiv_sql::ast::Statement;
use krishiv_sql::{StatementClass, TargetObject};

use super::{READ_ONLY_PRIVILEGES, ReadOnlyPolicy, required_targets};
use crate::session::{QueryEnv, Session, SessionMode};

/// `KRISHIV_SESSION_MODE_NOT_ALLOWED`: what a restricted session of `mode` refuses, by name.
pub(super) fn mode_not_allowed(mode: SessionMode, what: String) -> KrishivError {
    krishiv_common::error::KrishivSessionModeNotAllowed {
        mode: mode.name().to_owned(),
        what,
    }
    .into()
}

/// What a no-paths session's own refusal of `securable` (its text in the denial `e`) is told as:
/// a path or client code is `KRISHIV_SESSION_MODE_NOT_ALLOWED`; any other denial is the inner
/// policy's, the principal's grants, and stays as it is.
pub(super) fn no_paths_refusal(securable: &str, e: KrishivError) -> KrishivError {
    if securable.starts_with("path '") {
        mode_not_allowed(SessionMode::NoPaths, "a read or write by path".to_owned())
    } else if securable == udf_securable() {
        mode_not_allowed(SessionMode::NoPaths, "client code".to_owned())
    } else {
        e
    }
}

/// How `Securable::System("udf")` is shown in a denial (`Securable`'s `Display`).
fn udf_securable() -> String {
    Securable::System(crate::auth::SYSTEM_UDF.to_owned()).to_string()
}

/// Whether a no-paths session may run a statement of `class` (WR-1): `READ`, `WRITE` and `DDL`, and
/// from the class `SESSION` only a `USE` of the session's own current catalog or namespace. What
/// the statement names is then checked by the principal's grants, as in any session.
///
/// # Errors
/// `KRISHIV_SESSION_MODE_NOT_ALLOWED` naming the class.
pub(super) fn no_paths_statement(
    class: StatementClass,
    statement: &Statement,
) -> Result<(), KrishivError> {
    match class {
        StatementClass::Read | StatementClass::Write | StatementClass::Ddl => Ok(()),
        StatementClass::Session if matches!(statement, Statement::Use(_)) => Ok(()),
        StatementClass::Session | StatementClass::Admin => Err(mode_not_allowed(
            SessionMode::NoPaths,
            format!("a statement of class {}", class.name()),
        )),
    }
}

impl Session {
    /// A no-paths session (WR-1): tells its managed-directory rule which managed locations the
    /// statement about to run creates or writes, so the engine's own questions about them reach the
    /// principal's policy. A target that cannot be placed adds none (the statement then fails on
    /// its own checks).
    pub(super) fn expect_managed_dirs(&self, statement: &Statement, env: &QueryEnv) {
        let Some(managed) = &self.state.managed else {
            return;
        };
        let warehouse = self.warehouse_path();
        let mut dirs = Vec::new();
        for target in required_targets(statement, &env.parser) {
            if !matches!(
                target.privilege,
                Privilege::Create | Privilege::Modify | Privilege::Drop
            ) {
                continue;
            }
            // `CREATE TABLE` asks `Create` on the namespace that will hold the table: its table is
            // the one whose managed location the engine then asks about.
            let object = match target.object {
                TargetObject::ParentOf(name) => TargetObject::Table(name),
                other => other,
            };
            let Ok(securables) = self.securables_of(object, env) else {
                continue;
            };
            for securable in securables {
                if let Securable::Table(t) = securable
                    && let [namespace] = t.namespace.as_slice()
                {
                    dirs.push(crate::store::managed_location(
                        &warehouse, namespace, &t.name,
                    ));
                }
            }
        }
        managed.expect(&dirs);
    }
}

impl ReadOnlyPolicy {
    /// The policy of a no-paths session (WR-1): `inner` decides everything, so the principal's
    /// grants apply and nothing is widened, except that every question about a path and every one
    /// about client code (`System("udf")`) is refused, as a read-only session refuses the path
    /// ([`Self::for_session`]).
    #[must_use]
    pub(crate) fn for_no_paths_session(
        inner: Arc<dyn AccessPolicy>,
        managed: Arc<crate::grants::ManagedDirs>,
    ) -> Self {
        Self {
            refuse_paths: true,
            reads_only: false,
            refuse_client_code: true,
            managed: Some(managed),
            ..Self::new(inner)
        }
    }

    /// Whether `securable` and `privilege` are refused by this policy's own rule.
    pub(super) fn refuses(&self, securable: &Securable, privilege: Privilege) -> bool {
        (self.reads_only && !READ_ONLY_PRIVILEGES.contains(&privilege))
            || (self.refuse_paths
                && matches!(securable, Securable::Path(_))
                // A read by path is never the engine's own question, even inside a table the
                // statement writes: it would skip what the table read applies.
                && (READ_ONLY_PRIVILEGES.contains(&privilege)
                    || !self.managed.as_ref().is_some_and(|m| m.covers(securable))))
            || (self.refuse_client_code
                && matches!(securable, Securable::System(n) if n == crate::auth::SYSTEM_UDF))
    }
}
