// SPDX-License-Identifier: Apache-2.0
//! What a read-only or no-paths session also runs when a server keeps it between the statements of
//! one caller (the statement API's `session_id`): its own temporary views over a query, and one
//! setting. Nothing else of class `SESSION` is opened.

use std::sync::atomic::Ordering;

use krishiv_common::error::KrishivError;
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{Reset, Set, SetKind, Statement};

use super::mode_not_allowed;
use crate::session::{Session, SessionState};

/// The one setting a kept restricted session may change, by this exact spelling only.
const KEPT_SETTING: &str = "spark.sql.shuffle.partitions";

/// The most temporary views a kept restricted session holds at once.
pub(crate) const MAX_KEPT_VIEWS: usize = 100;

impl Session {
    /// Marks this session as one a server keeps between the SQL statements of one caller. A
    /// read-only or no-paths session then also runs `CREATE [OR REPLACE] TEMPORARY VIEW .. AS
    /// query`, `DROP VIEW` of such a view, and `SET` and `RESET` of `spark.sql.shuffle.partitions`;
    /// every other statement, and the DataFrame and catalog API, keep the rules of its mode. In any
    /// other session it changes nothing.
    ///
    /// A session cloned or derived from this one is not marked. For server adapters; not meant as
    /// user API.
    pub fn keep_for_statements(&self) {
        self.state
            .kept_for_statements
            .store(true, Ordering::Release);
    }
}

impl SessionState {
    /// Whether the kept-session rules apply: a restricted session a server marked.
    pub(crate) fn kept_restricted(&self) -> bool {
        self.mode.restricted() && self.kept_for_statements.load(Ordering::Acquire)
    }

    /// Whether `key` is the setting this session may change although it is restricted.
    pub(crate) fn kept_setting(&self, key: &str) -> bool {
        key == KEPT_SETTING && self.kept_restricted()
    }

    /// The refusal of a temporary view past [`MAX_KEPT_VIEWS`].
    pub(crate) fn too_many_kept_views(&self) -> KrishivError {
        mode_not_allowed(
            self.mode,
            format!("more than {MAX_KEPT_VIEWS} temporary views in one session"),
        )
    }

    /// Whether a kept restricted session runs `statement` beside what its mode runs. A
    /// `CreateView` is always local and over a query: a global view and one over files
    /// (`USING`) are other statements. A `DROP VIEW` of a stored view has the class `DDL`.
    pub(super) fn kept_statement(&self, statement: &Statement, class: StatementClass) -> bool {
        if class != StatementClass::Session {
            return false;
        }
        match statement {
            Statement::CreateView(_) | Statement::DropView(_) => self.kept_restricted(),
            Statement::Set(Set {
                kind: SetKind::Assign { key, .. },
                ..
            })
            | Statement::Reset(Reset { key: Some(key), .. }) => self.kept_setting(key),
            _ => false,
        }
    }
}
