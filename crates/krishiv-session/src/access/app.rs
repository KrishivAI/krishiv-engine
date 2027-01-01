// SPDX-License-Identifier: Apache-2.0
//! An app session's own rules (DP-E2): a principal with an acting app
//! ([`Principal::acting_app`](krishiv_common::principal::Principal)) reads and writes rows under its
//! grants, and changes no catalog object, grant, managed setting or schema whatever its grants allow.
//!
//! Two checks, each enough for `CREATE`, `DROP`, `ALTER` and `GRANT`: the statement list
//! ([`krishiv_sql::app_refusal`], before any target is looked at) and [`AppPolicy`] over the
//! principal's policy. What only the first one catches (`TRUNCATE`, `ANALYZE`, `saveAsTable` in append
//! mode, schema evolution, a write by path) asks privileges that a plain row write asks too.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::Statement;

use super::audit_records::log_denial_by;
use super::own_refusals::OwnRefusals;
use crate::session::{Session, SessionState};

/// The mode name in an app session's refusals, and the provider they are audited under.
const APP: &str = "app";

/// The policy a session of `principal` decides with: `policy`, under [`AppPolicy`] when an app acts
/// for the principal.
pub(crate) fn app_policy(
    principal: &Principal,
    policy: Arc<dyn AccessPolicy>,
) -> Arc<dyn AccessPolicy> {
    if principal.acting_app.is_some() {
        Arc::new(AppPolicy {
            inner: policy,
            own: OwnRefusals::default(),
        })
    } else {
        policy
    }
}

/// Refuses `state`'s session `what` if an app acts for its principal, with one audit record.
pub(crate) fn refuse_app_in(
    state: &SessionState,
    class: StatementClass,
    what: impl Into<String>,
) -> Result<(), KrishivError> {
    if state.principal.acting_app.is_none() {
        return Ok(());
    }
    let e: KrishivError = krishiv_common::error::KrishivSessionModeNotAllowed {
        mode: APP.to_owned(),
        what: what.into(),
    }
    .into();
    log_denial_by(state, class, &e, Some(APP));
    Err(e)
}

impl Session {
    /// Refuses `what` with `KRISHIV_SESSION_MODE_NOT_ALLOWED` (mode `app`) and one `krishiv::audit`
    /// record when an app acts for this session's principal ([`Self::is_app`]); `Ok` otherwise.
    ///
    /// Public for server adapters that refuse a request before the session sees it; not meant as
    /// user API.
    ///
    /// # Errors
    /// The refusal.
    pub fn refuse_app(&self, class: StatementClass, what: &str) -> Result<(), KrishivError> {
        refuse_app_in(&self.state, class, what)
    }

    /// [`refuse_app`](Self::refuse_app) for a write whose `options` change the table's schema: such an
    /// option passes only when its value is plainly `false`.
    pub(crate) fn refuse_app_schema_options(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let changes = options.iter().any(|(key, value)| {
            krishiv_sql::is_schema_change_option(key)
                && value
                    .as_plain()
                    .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
        });
        if changes {
            self.refuse_app(
                StatementClass::Write,
                "a write that changes the table's schema",
            )?;
        }
        Ok(())
    }

    /// The first check of an app session: what kind of statement this is.
    pub(super) fn app_statement(
        &self,
        statement: &Statement,
        class: StatementClass,
    ) -> Result<(), KrishivError> {
        if !self.is_app() {
            return Ok(());
        }
        let refused = match statement {
            // `DROP VIEW x` of a temporary view is the session's own state; the caller resolved
            // which one it is, and a stored view is a `DDL`.
            Statement::DropView(_) if class == StatementClass::Ddl => Some("DROP VIEW"),
            _ => krishiv_sql::app_refusal(statement),
        };
        match refused {
            Some(what) => self.refuse_app(class, what),
            None => Ok(()),
        }
    }
}

/// The policy of an app session: denies the privileges that change a catalog object, a grant or a
/// managed setting, and lets `inner` decide the rest.
#[derive(Clone)]
struct AppPolicy {
    inner: Arc<dyn AccessPolicy>,
    /// Its own refusals: never told to `inner`.
    own: OwnRefusals,
}

impl std::fmt::Debug for AppPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppPolicy").finish_non_exhaustive()
    }
}

/// Whether an app session is refused `privilege` on `securable` whatever its principal holds.
///
/// `Create` and `Modify` on a path pass: every write of a managed table asks them of its directory.
/// A write to a path the user named is refused where it enters: the statement list,
/// `DataFrameWriter::save`, `delta_path_table`, `row_level_target`, a view over files
/// (`authorize_view_root`) and a checkpoint directory.
fn refuses(securable: &Securable, privilege: Privilege) -> bool {
    match securable {
        Securable::Path(_) => false,
        Securable::System(_) => matches!(privilege, Privilege::Manage | Privilege::Impersonate),
        _ => matches!(
            privilege,
            Privilege::Create | Privilege::Drop | Privilege::Manage | Privilege::Impersonate
        ),
    }
}

impl AccessPolicy for AppPolicy {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if refuses(securable, privilege) {
            self.own.refused(securable, privilege);
            return Box::pin(std::future::ready(Ok(AccessDecision::Deny {
                reason: "an app session changes no catalog object, grant or managed setting"
                    .to_owned(),
            })));
        }
        self.own.passed_on();
        self.inner.check(principal, securable, privilege)
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        if self.own.take(securable, privilege) {
            return;
        }
        self.inner.denied(principal, securable, privilege);
    }

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, items)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        if self.own.latest() {
            return None;
        }
        self.inner.refusal_label()
    }
}
