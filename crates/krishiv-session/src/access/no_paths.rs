// SPDX-License-Identifier: Apache-2.0
//! The no-paths session mode's own rules (WR-1): which statement classes it runs, its refusal
//! error and how its policy decides a question.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AccessPolicy, Privilege, Securable};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Statement;

use super::{
    GLOBAL_TEMP, READ_ONLY_PRIVILEGES, READ_ONLY_PROVIDER, ReadOnlyPolicy, audit_read_only,
};
use crate::session::{Session, SessionMode, SessionState};

/// The provider name a refusal in `mode` is audited under: `no_paths` for a no-paths session, else `read_only`.
pub(super) fn refusal_provider(mode: SessionMode) -> &'static str {
    match mode {
        mode if mode.no_paths() => "no_paths",
        _ => READ_ONLY_PROVIDER,
    }
}

/// The privileges over other principals' work that a no-paths session refuses whatever role the
/// principal holds: `Monitor` (everybody's rows in `system.queries`, with their statement texts,
/// `system.sessions` and `system.operators`) and `Operate` (stopping them). A role that may write
/// holds both, so without this a caller that only writes its own tables would read everybody's
/// statements. The `system` tables then hold the caller's own rows, as in a read-only session.
pub(super) const WATCHES_OTHERS: [Privilege; 2] = [Privilege::Monitor, Privilege::Operate];

/// `KRISHIV_SESSION_MODE_NOT_ALLOWED`: what a restricted session of `mode` refuses, by name.
pub(crate) fn mode_not_allowed(mode: SessionMode, what: String) -> KrishivError {
    krishiv_common::error::KrishivSessionModeNotAllowed {
        mode: mode.name().to_owned(),
        what,
    }
    .into()
}

/// What a no-paths session's own refusal of `privilege` on `securable` (their texts in the denial
/// `e`) is told as: a path, client code or one of [`WATCHES_OTHERS`] is `KRISHIV_SESSION_MODE_NOT_ALLOWED`; any other denial is the inner
/// policy's, the principal's grants, and stays as it is.
pub(super) fn no_paths_refusal(securable: &str, privilege: &str, e: KrishivError) -> KrishivError {
    if securable.starts_with("path '") && crate::grants::ManagedDirs.covers_display(securable) {
        // The engine's own question about a managed table's directory, which the principal's
        // grants denied: the denial is theirs, not the mode's.
        e
    } else if securable.starts_with("path '") {
        mode_not_allowed(SessionMode::NoPaths, "a read or write by path".to_owned())
    } else if securable == udf_securable() {
        mode_not_allowed(SessionMode::NoPaths, "client code".to_owned())
    } else if WATCHES_OTHERS.iter().any(|p| p.to_string() == privilege) {
        mode_not_allowed(
            SessionMode::NoPaths,
            format!("what needs the privilege {privilege}"),
        )
    } else {
        e
    }
}

/// How `Securable::System("udf")` is shown in a denial (`Securable`'s `Display`).
fn udf_securable() -> String {
    Securable::System(crate::auth::SYSTEM_UDF.to_owned()).to_string()
}

/// What a data-only session's own refusal of `privilege` on `securable` (their texts in the denial
/// `e`) is told as: `KRISHIV_IMPERSONATION_DATA_ONLY`, which names the operator's setting. Any other
/// denial is the inner policy's and stays as it is.
pub(super) fn data_only_refusal(securable: &str, privilege: &str, e: KrishivError) -> KrishivError {
    let what = if securable == udf_securable() {
        "client code".to_owned()
    } else if WATCHES_OTHERS
        .iter()
        .chain([&Privilege::Manage])
        .any(|p| p.to_string() == privilege)
    {
        format!("what needs the privilege {privilege}")
    } else {
        return e;
    };
    krishiv_common::error::KrishivImpersonationDataOnly { what }.into()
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

/// Refuses a no-paths session's change (`privilege` other than a read) of a global temporary view
/// or of `global_temp`: every session of the principal shares them, whatever its mode. Asked
/// whatever the grants say; the refusal is audited as the mode's own.
///
/// # Errors
/// `KRISHIV_SESSION_MODE_NOT_ALLOWED`.
pub(super) fn refuse_global_temp(
    state: &SessionState,
    class: StatementClass,
    securable: &Securable,
    privilege: Privilege,
) -> Result<(), KrishivError> {
    let (catalog, namespace) = match securable {
        Securable::Table(t) | Securable::View(t) => (t.catalog.as_str(), t.namespace.as_slice()),
        Securable::Namespace(parts) => match parts.split_first() {
            Some((catalog, namespace)) => (catalog.as_str(), namespace),
            None => return Ok(()),
        },
        _ => return Ok(()),
    };
    if !state.mode.no_paths()
        || READ_ONLY_PRIVILEGES.contains(&privilege)
        // A declared catalog may have a schema of that name; it is not the shared one.
        || !catalog.eq_ignore_ascii_case(crate::catalog::CATALOG)
        || !matches!(namespace, [n] if n.eq_ignore_ascii_case(GLOBAL_TEMP))
    {
        return Ok(());
    }
    Err(global_temp_refusal(state, class))
}

/// The audited refusal of a change of a global temporary view.
fn global_temp_refusal(state: &SessionState, class: StatementClass) -> KrishivError {
    let what = "a change of a global temporary view".to_owned();
    audit_read_only(state, class, mode_not_allowed(state.mode, what))
}

impl Session {
    /// Refuses the rename of a temporary view, `shared` or the session's own, in a restricted
    /// session. Asked where the view is renamed: it may have been made after the statement was
    /// checked as one on a stored object.
    ///
    /// # Errors
    /// The mode's refusal.
    pub(crate) fn may_rename_view(&self, shared: bool) -> Result<(), KrishivError> {
        let mode = self.state.mode;
        if shared && mode.no_paths() {
            return Err(global_temp_refusal(&self.state, StatementClass::Ddl));
        }
        if mode.restricted() {
            return Err(self.refuse_read_only(StatementClass::Session));
        }
        Ok(())
    }
}

impl ReadOnlyPolicy {
    /// The policy of a no-paths session (WR-1): `inner` decides everything, so the principal's
    /// grants apply and nothing is widened, except that every question about a path and every one
    /// about client code (`System("udf")`) is refused, as a read-only session refuses the path
    /// ([`Self::for_session`]), and so is each of [`WATCHES_OTHERS`].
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
            || (!self.reads_only && WATCHES_OTHERS.contains(&privilege))
            || (self.data_only && privilege == Privilege::Manage)
            || (self.refuse_paths
                && matches!(securable, Securable::Path(_))
                // A read by path is never the engine's own question, even inside a table the
                // statement writes: it would skip what the table read applies.
                && (READ_ONLY_PRIVILEGES.contains(&privilege)
                    || !self.managed.as_ref().is_some_and(|m| m.covers(securable))))
            || (self.refuse_client_code
                && matches!(securable, Securable::System(n) if n == crate::auth::SYSTEM_UDF))
            || (self.refuse_history && super::read_only::is_query_history(securable))
    }
}

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::{AllowAll, Principal, PrincipalKind, insufficient_permissions};

    use super::*;

    #[test]
    fn the_role_never_gives_a_no_paths_session_monitor_or_operate() {
        let inner: Arc<dyn AccessPolicy> = Arc::new(AllowAll);
        let managed = Arc::new(crate::grants::ManagedDirs);
        let no_paths = ReadOnlyPolicy::for_no_paths_session(Arc::clone(&inner), managed);
        let system = Securable::System(crate::system::SYSTEM.to_owned());
        for privilege in WATCHES_OTHERS {
            assert!(no_paths.refuses(&system, privilege), "{privilege}");
        }
        for privilege in [Privilege::Select, Privilege::Browse, Privilege::Modify] {
            assert!(!no_paths.refuses(&system, privilege), "{privilege}");
        }
    }

    #[test]
    fn a_refusal_names_the_privilege_and_the_mode() {
        let principal = Principal::new("ana", PrincipalKind::User);
        let system = Securable::System(crate::system::SYSTEM.to_owned());
        let told = |privilege: Privilege| {
            let e = insufficient_permissions(&principal, &system, privilege);
            no_paths_refusal(&system.to_string(), &privilege.to_string(), e)
        };
        let monitor = told(Privilege::Monitor);
        assert_eq!(
            monitor.error_class().name(),
            "KRISHIV_SESSION_MODE_NOT_ALLOWED"
        );
        assert!(monitor.to_string().contains("MONITOR"), "{monitor}");
        // The grants' own refusal stays what it is.
        assert_eq!(
            told(Privilege::Modify).error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS"
        );
    }

    #[tokio::test]
    async fn a_grant_denied_on_the_directory_the_engine_works_in_stays_the_grants_denial() {
        let principal = Principal::new("ana", PrincipalKind::User);
        let path = |text: &str| {
            Securable::Path(krishiv_common::secret::OptionValue::from_user(
                "path",
                text.to_owned(),
            ))
        };
        let told = |at: &Securable| {
            let e = insufficient_permissions(&principal, at, Privilege::Modify);
            no_paths_refusal(&at.to_string(), &Privilege::Modify.to_string(), e)
        };
        let own = path("/wh/n/part-0");
        // A path the user wrote is the mode's refusal; the engine's own question is not.
        assert_eq!(
            told(&own).error_class().name(),
            "KRISHIV_SESSION_MODE_NOT_ALLOWED"
        );
        crate::grants::engine_dir(true, std::path::Path::new("/wh/n"), async {
            assert_eq!(
                told(&own).error_class().name(),
                "KRISHIV_INSUFFICIENT_PERMISSIONS"
            );
            assert_eq!(
                told(&path("/wh/other/part-0")).error_class().name(),
                "KRISHIV_SESSION_MODE_NOT_ALLOWED"
            );
        })
        .await;
    }
}
