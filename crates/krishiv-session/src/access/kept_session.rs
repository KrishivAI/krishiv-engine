// SPDX-License-Identifier: Apache-2.0
//! What a read-only or no-paths session also runs when a server keeps it between the statements of
//! one caller (the statement API's `session_id`): its own temporary views over a query, and one
//! setting. Nothing else of class `SESSION` is opened.

use krishiv_common::error::KrishivError;
use krishiv_sql::ast::{Reset, Set, SetKind, Statement};
use krishiv_sql::{StatementClass, TargetObject};

use super::mode_not_allowed;
use crate::session::{QueryEnv, Session, SessionMode};

/// The one setting a kept restricted session may change, by this exact spelling only.
const KEPT_SETTING: &str = "spark.sql.shuffle.partitions";

/// The most temporary views a restricted session creates with SQL.
pub(crate) const MAX_RESTRICTED_VIEWS: usize = 100;

/// Whether `key` is the setting a kept restricted session may change.
pub(crate) fn is_kept_setting(key: &str) -> bool {
    key == KEPT_SETTING
}

/// The refusal of a temporary view past [`MAX_RESTRICTED_VIEWS`] in a session of `mode`.
pub(crate) fn too_many_views(mode: SessionMode) -> KrishivError {
    mode_not_allowed(
        mode,
        format!("more than {MAX_RESTRICTED_VIEWS} temporary views in one session"),
    )
}

impl Session {
    /// A handle of this session for one SQL statement of a caller whose session the server keeps.
    /// In a read-only or no-paths session it also runs `CREATE [OR REPLACE] TEMPORARY VIEW .. AS
    /// query`, `DROP VIEW` of such a view, and `SET` and `RESET` of `spark.sql.shuffle.partitions`;
    /// every other statement, and the DataFrame and catalog API, keep the rules of the mode. In any
    /// other session it changes nothing.
    ///
    /// Only the handle is marked, not the session: another handle of it, and what the statement
    /// runs inside itself (a script, `EXECUTE IMMEDIATE`), keep the rules of the mode. For server
    /// adapters; not meant as user API.
    #[must_use]
    pub fn kept_for_statements(&self) -> Self {
        let mut handle = self.clone();
        handle.kept_for_statements = true;
        handle
    }

    /// Whether the kept-session rules apply: a marked handle of a restricted session.
    pub(crate) fn kept_restricted(&self) -> bool {
        self.state.mode.restricted() && self.kept_for_statements
    }

    /// Refuses the drop of a temporary view of this session where its mode does: in a restricted
    /// session, unless `by_drop_view` and this is a kept handle. Asked where the view is dropped: it
    /// may have been made after the statement was checked as one on a stored object.
    ///
    /// # Errors
    /// The mode's refusal of a statement of class `SESSION`.
    pub(crate) fn may_drop_own_view(&self, by_drop_view: bool) -> Result<(), KrishivError> {
        if self.state.mode.restricted() && !(by_drop_view && self.kept_restricted()) {
            return Err(self.refuse_read_only(StatementClass::Session));
        }
        Ok(())
    }

    /// Whether `statement`, of `class`, is a kept session's `DROP VIEW session.v` of its own view
    /// `object`. It runs as `DROP VIEW v` does: no catalog object is asked about or listed.
    pub(super) fn kept_own_drop(
        &self,
        statement: &Statement,
        object: TargetObject<'_>,
        class: Option<StatementClass>,
        env: &QueryEnv,
    ) -> bool {
        class == Some(StatementClass::Session)
            && matches!(statement, Statement::DropPermanentView(_))
            && self.kept_restricted()
            && self.targets_own_view(statement, object, env)
    }

    /// Whether `key` is the setting this handle may change although its session is restricted.
    pub(crate) fn kept_setting(&self, key: &str) -> bool {
        is_kept_setting(key) && self.kept_restricted()
    }

    /// Whether this handle runs `statement` beside what the session's mode runs. A `CreateView` is
    /// always local and over a query; the long form is taken only when it means the same (a
    /// `COMMENT` or a `session.` name), so neither a global view nor one over files (`USING`). A
    /// `DROP VIEW` of a stored view has the class `DDL`; of an own view it is taken as `v`, `session.v`
    /// and `system.session.v`, while `DROP TABLE` and a rename of one stay refused.
    pub(super) fn kept_statement(
        &self,
        statement: &Statement,
        class: StatementClass,
        env: &QueryEnv,
    ) -> bool {
        if class != StatementClass::Session || !self.kept_restricted() {
            return false;
        }
        match statement {
            Statement::CreateView(_) | Statement::DropView(_) | Statement::DropPermanentView(_) => {
                true
            }
            // A name that cannot be read is no such view: the mode's refusal stands.
            Statement::CreatePermanentView(v) => {
                !v.global
                    && v.using.is_none()
                    && self.is_requalified_temp_view(v, env).unwrap_or(false)
            }
            Statement::Set(Set {
                kind: SetKind::Assign { key, .. },
                ..
            })
            | Statement::Reset(Reset { key: Some(key), .. }) => is_kept_setting(key),
            _ => false,
        }
    }
}
