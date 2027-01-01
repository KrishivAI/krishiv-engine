// SPDX-License-Identifier: Apache-2.0
//! The session's name resolution while the current catalog is `system` or a declared one.

use krishiv_common::error::KrishivError;

use super::{SYSTEM, is_system};
use crate::session::Session;

/// Resolution of bare names while the current catalog is `system`, which holds no stored objects:
/// a bare name must not fall through to `spark_catalog.default`, which authorization did not check.
impl Session {
    /// The namespace a bare name of a stored object resolves in, refused under `system` and under a
    /// declared catalog ([`Self::refuse_declared_current`]).
    pub(crate) fn stored_namespace(&self) -> Result<String, KrishivError> {
        self.refuse_declared_current()?;
        let (catalog, namespace) = self.state.catalog.position_pair();
        if is_system(&catalog) {
            return Err(krishiv_common::error::SchemaNotFound {
                schema_name: format!("`{catalog}`"),
            }
            .into());
        }
        Ok(namespace)
    }

    /// The permit of a query that reads only `system.*` (never queued behind the load it
    /// inspects): it starts at once, so its row has a start time.
    pub(crate) fn exempt_permit(&self, log_id: &str) -> crate::admission::Permit {
        self.state.queries.mark_started(log_id, None, 0);
        crate::admission::Permit::unlimited()
    }

    /// Whether `parts`, the name after `USE NAMESPACE|DATABASE|SCHEMA`, is a namespace of the current `system`
    /// catalog (which has none): any name while it is current. No part of such a name is a catalog, so
    /// `USE NAMESPACE spark_catalog.db` under `system` names `` `system`.`spark_catalog`.`db` ``;
    /// `USE spark_catalog.db` is the way to the session catalog.
    pub(crate) fn names_a_system_namespace(&self) -> bool {
        is_system(&self.state.catalog.current_catalog())
    }

    /// A namespace named on its own (`SHOW TABLES IN ns`, `DESCRIBE SCHEMA ns`): `system` itself stays
    /// nameable (it lists the system tables), any other is refused under `system`.
    pub(crate) fn namespace_arg(&self, ns: &str) -> Result<String, KrishivError> {
        if is_system(ns) || ns.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) {
            return Ok(ns.to_owned());
        }
        self.function_namespace(ns)
    }

    /// Refuses a namespace or table command that would resolve in the current catalog when that is
    /// a declared one: a declared catalog resolves names in queries only for now (design P3-T067
    /// PR-58a), and the embedded catalog is never read or changed in its name. `spark_catalog.<ns>`
    /// forms, `global_temp` and temporary views are not refused.
    pub(crate) fn refuse_declared_current(&self) -> Result<(), KrishivError> {
        let catalog = self.state.catalog.current_catalog();
        if is_system(&catalog) || catalog.eq_ignore_ascii_case(crate::catalog::CATALOG) {
            return Ok(());
        }
        Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: format!(
                "namespace and table commands in the declared catalog `{}`",
                catalog.replace('`', "``")
            ),
        }
        .into())
    }

    /// Whether `name` (any letter case) names a catalog this session sees: the session catalog,
    /// `system`, or a declared catalog visible to its principal (a hidden one is absent).
    pub(crate) fn is_catalog_name(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case(crate::catalog::CATALOG)
            || is_system(name)
            || self.declared_catalogs().canonical(name).is_some()
    }

    /// The namespace `ns` of a stored object (a function, a namespace named on its own): refused under `system`, which has none,
    /// and under a declared catalog ([`Self::refuse_declared_current`]).
    pub(crate) fn function_namespace(&self, ns: &str) -> Result<String, KrishivError> {
        self.refuse_declared_current()?;
        if is_system(&self.state.catalog.current_catalog()) {
            return Err(krishiv_common::error::SchemaNotFound {
                schema_name: format!("`system`.`{ns}`"),
            }
            .into());
        }
        Ok(ns.to_owned())
    }

    /// Whether `name` (bare, as written) is a temporary view or table of the session, which
    /// resolves before any catalog.
    pub(crate) fn is_temp_name(&self, name: &str, env: &crate::session::QueryEnv) -> bool {
        !crate::catalog::is_global_key(name)
            && self
                .state
                .catalog
                .exists(name, env.analysis.conf.case_sensitive)
    }

    /// The namespace `parts` (a table or view name as written) resolve in: the current one, and a
    /// bare name is `TABLE_OR_VIEW_NOT_FOUND` under `system`.
    pub(crate) fn namespace_for(
        &self,
        parts: &[String],
        env: &crate::session::QueryEnv,
    ) -> Result<String, KrishivError> {
        self.namespace_with(parts, env, true)
    }

    /// [`namespace_for`](Self::namespace_for) for the target a writer creates or appends to: a stored table,
    /// so a temporary relation of the same bare name is no exemption under `system`.
    pub(crate) fn namespace_for_stored(
        &self,
        parts: &[String],
        env: &crate::session::QueryEnv,
    ) -> Result<String, KrishivError> {
        self.namespace_with(parts, env, false)
    }

    fn namespace_with(
        &self,
        parts: &[String],
        env: &crate::session::QueryEnv,
        temp_exempt: bool,
    ) -> Result<String, KrishivError> {
        // A bare name is the session's temporary view or nothing; a two-part name is a namespace of the
        // CURRENT catalog, and `system` has none.
        let global =
            parts.len() == 2 && parts[0].eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE);
        if !global
            && (parts.len() == 2
                || (parts.len() == 1 && !(temp_exempt && self.is_temp_name(&parts[0], env))))
            && env.catalog.in_system()
        {
            return Err(krishiv_common::error::TableOrViewNotFound {
                relation_name: format!("`{}`", parts.join("`.`")),
                // From the query's own snapshot, not the session as it is now.
                search_path: crate::catalog::render_search_path(&env.catalog.sql_path_snapshot()),
            }
            .into());
        }
        if !global
            && (parts.len() == 2
                || (parts.len() == 1 && !(temp_exempt && self.is_temp_name(&parts[0], env))))
        {
            self.refuse_declared_current()?;
        }
        Ok(env.catalog.namespace().join("."))
    }

    /// The namespace a bare name of a stored object resolves in, from the query's own catalog snapshot
    /// (the one the statement was authorized in), refused under `system`.
    pub(crate) fn stored_namespace_in(
        &self,
        env: &crate::session::QueryEnv,
    ) -> Result<String, KrishivError> {
        if env.catalog.in_system() {
            return Err(krishiv_common::error::SchemaNotFound {
                schema_name: format!("`{SYSTEM}`"),
            }
            .into());
        }
        self.refuse_declared_current()?;
        Ok(env.catalog.namespace().join("."))
    }
}
