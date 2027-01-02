// SPDX-License-Identifier: Apache-2.0
//! `Session::expand_plan`: a query's views inlined, with the views of declared catalogs loaded in rounds.

use super::*;
use crate::catalog::{CatalogViewSource, Expansion, StoredViews, expand_views};

impl Session {
    /// `plan` with its views inlined. Expansion does no I/O: it names the catalog views it misses, they are loaded
    /// here, and the original plan is expanded again until none is missing. Nothing a load answered is raised
    /// before the caller authorized [`Expansion::reads`].
    pub(crate) async fn expand_plan(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
    ) -> Result<Expansion, KrishivError> {
        let mut source =
            CatalogViewSource::new(&*env.analysis.catalogs, env.analysis.conf.case_sensitive);
        loop {
            let mut expansion = self.expand_loaded(plan, env, &source)?;
            let missing = std::mem::take(&mut expansion.missing_views);
            if missing.is_empty() {
                return Ok(expansion);
            }
            source.load(missing).await;
        }
    }

    /// One round of [`Self::expand_plan`], with the catalog views `source` has loaded.
    fn expand_loaded(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
        source: &CatalogViewSource<'_>,
    ) -> Result<Expansion, KrishivError> {
        #[cfg(feature = "lance")]
        let search_catalogs = self.declared_catalogs().names();
        let next_source = || self.next_source_id();
        let file_format = |name: &str| {
            env.analysis
                .files
                .as_ref()
                .is_some_and(|f| f.source_kind(name) == krishiv_plan::analyzer::SourceKind::File)
        };
        expand_views(
            &self.state.catalog,
            plan,
            env.analysis.conf.case_sensitive,
            Some(&StoredViews {
                parser: env.parser,
                session_qualifier: self.session_qualifier(),
                next_source: &next_source,
                namespace: env
                    .catalog
                    .namespace()
                    .first()
                    .cloned()
                    .unwrap_or_else(|| self.state.catalog.current_namespace()),
                path: env.catalog.sql_path_snapshot(),
                binding_enabled: crate::view_schema::binding_enabled(&env.config),
                outside_session: !env.catalog.in_session_catalog(),
                cte_precedence: env.analysis.conf.cte_precedence,
                qualify: Some(&|e, namespace, path, rule| {
                    env.sql_functions
                        .qualify_calls(e, namespace, path, self.state.profile, rule)
                }),
                qualify_table: Some(&|name, namespace, path, rule| {
                    env.sql_functions.qualify_table_call(
                        name,
                        namespace,
                        path,
                        self.state.profile,
                        rule,
                    )
                }),
                zone: env.analysis.conf.session_zone,
                stored_body: false,
                declared: Some(env.catalog.declared_views()),
                file_format: Some(&file_format),
                catalog_views: Some(source),
                #[cfg(feature = "lance")]
                search_catalogs: &search_catalogs,
            }),
        )
    }
}
