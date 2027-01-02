// SPDX-License-Identifier: Apache-2.0
//! `DROP VIEW name` without a namespace: a temporary view of the session, or else the stored view of
//! the current namespace, dropped as `DROP VIEW <namespace>.<name>` with that statement's class,
//! access check and ownership change.

use krishiv_common::error::KrishivError;
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{DdlName, DropPermanentView, DropView, ObjectName, Statement};

use crate::catalog::is_global_key;
use crate::dataframe::DataFrame;
use crate::session::Session;

impl Session {
    /// Runs `DROP VIEW [IF EXISTS] name` over the temporary views,
    /// returning an empty frame as in Spark.
    pub(crate) async fn exec_drop_view(
        &self,
        v: &DropView,
        env: &crate::session::QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let Some(stored) = self.stored_drop_view(v, env) else {
            self.state
                .catalog
                .drop_table(&v.name.value, env.analysis.conf.case_sensitive);
            self.state
                .cache
                .forget_view(&v.name.value, env.analysis.conf.case_sensitive);
            return self.empty_frame().await;
        };
        // The stored view of the bare name: the checks and ownership change of
        // `DROP VIEW <current namespace>.<name>`, which `statement_targets` cannot give a
        // statement that may name a temporary view. The name is placed first, so a current
        // namespace that holds no stored views (`system`) keeps its `SCHEMA_NOT_FOUND`.
        if self.names_declared_view(v, env) {
            self.authorize_statement(&stored, StatementClass::Ddl, env)
                .await?;
            let name = bare_name(v);
            if let Some(done) = self.declared_drop_view(&name, v.if_exists, env).await? {
                return Ok(done);
            }
        }
        self.stored_namespace_in(env)?;
        self.authorize_statement(&stored, StatementClass::Ddl, env)
            .await?;
        let drop = async { self.drop_bare_stored_view(&v.name.value, v.if_exists, env) };
        match self.owner_change(&stored, env) {
            Some(change) => self.with_owner_change(change, env, drop).await?,
            None => drop.await?,
        }
        self.empty_frame().await
    }

    /// The class `statement` runs under: `krishiv_sql::classify_with`, except that a bare
    /// `DROP VIEW name` of a stored view is `DDL`, the class of the qualified drop it runs as
    /// ([`Self::stored_drop_view`]), for its access check, the drain refusal, `system.queries`
    /// and the analyze API alike. Where the current namespace holds no stored views (`system`)
    /// the statement keeps its class and fails as before.
    pub(crate) fn statement_class(
        &self,
        statement: &Statement,
        env: &crate::session::QueryEnv,
    ) -> StatementClass {
        if self.bare_stored_drop(statement, env).is_some() {
            return StatementClass::Ddl;
        }
        krishiv_sql::classify_with(statement, &env.parser)
    }

    /// The qualified drop that `statement` runs as when it is a bare `DROP VIEW name` of a stored view: one of a
    /// declared current catalog, or of a current namespace that holds stored views. `None` for every other
    /// statement. Its class ([`Self::statement_class`]) and its targets (`Session::add_targets`) both follow this.
    pub(crate) fn bare_stored_drop(
        &self,
        statement: &Statement,
        env: &crate::session::QueryEnv,
    ) -> Option<Statement> {
        let Statement::DropView(v) = statement else {
            return None;
        };
        self.stored_drop_view(v, env)
            .filter(|_| self.names_declared_view(v, env) || self.stored_namespace_in(env).is_ok())
    }

    /// The `DROP VIEW <current namespace>.<name>` that `DROP VIEW name` stands for when `name`
    /// names no temporary view of the session (`None` when it does: that view is dropped).
    fn stored_drop_view(&self, v: &DropView, env: &crate::session::QueryEnv) -> Option<Statement> {
        if !is_global_key(&v.name.value)
            && !crate::python_sources::is_python_source_name(&v.name.value)
            && self
                .state
                .catalog
                .exists(&v.name.value, env.analysis.conf.case_sensitive)
        {
            return None;
        }
        Some(Statement::DropPermanentView(DropPermanentView {
            if_exists: v.if_exists,
            name: bare_name(v),
            span: v.span,
        }))
    }

    /// Whether the bare `name` of `DROP VIEW name` is looked up in a declared current catalog.
    fn names_declared_view(&self, v: &DropView, env: &crate::session::QueryEnv) -> bool {
        self.declared_parts(vec![v.name.value.clone()], env)
            .is_some()
    }
}

/// The name of `DROP VIEW name` as the qualified drop takes it.
fn bare_name(v: &DropView) -> DdlName {
    DdlName::Parts(ObjectName {
        parts: vec![v.name.clone()],
        span: v.name.span,
    })
}
