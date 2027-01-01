// SPDX-License-Identifier: Apache-2.0
//! What an analyzed query records about the views it read: where each landed in the plan, the read report, and
//! the securables of the views themselves. Also the right to run a client's code (a data source, a Python or
//! WebAssembly function), asked at each analysis.

use krishiv_plan::analyzer::views::{MetricSource, ViewExpansion, locate_views, view_reads};
use krishiv_plan::analyzer::{
    AnalysisMode, Privilege, Securable, SecurableUse, TableIdent, authorize,
};

use super::*;

/// Fills the view side table and the read report of `analyzed` from the views and metric views the query
/// `inlined`, with those its functions' bodies read, and adds each of the authorized `views` to its securables.
pub(super) fn record_views(
    analyzed: &mut AnalyzedPlan,
    env: &QueryEnv,
    mut inlined: Vec<ViewExpansion>,
    mut metrics: Vec<MetricSource>,
    views: Vec<TableIdent>,
) {
    inlined.extend(env.sql_functions.body_views());
    metrics.extend(env.sql_functions.body_metrics());
    analyzed.views = locate_views(analyzed.plan.root(), inlined);
    analyzed.view_reads = view_reads(analyzed.plan.root(), &analyzed.views, &metrics);
    for view in views {
        let securable = Securable::View(view);
        if !analyzed.securables.iter().any(|s| s.securable == securable) {
            analyzed.securables.push(SecurableUse {
                securable,
                privilege: env.analysis.mode.read_privilege(),
                columns: std::collections::BTreeSet::new(),
            });
        }
    }
}

impl Session {
    /// `Usage` on `System("udf")` when the query `analyzed` runs a client's code: it reads a table over a
    /// client's data source, whose code runs from physical planning on, or it calls a Python or WebAssembly
    /// function, as an expression, a table function or a relation (`mapInArrow`, `transformWithState`). Also
    /// through a view or a registered function made while the right still held.
    /// The use joins the securables, so a running stream asks it again between its epochs and
    /// [`crate::Analysis::check_read_only`] refuses the query. Code of the embedder needs no right: its
    /// sources ([`SourceCode`](crate::catalog::SourceCode)) and its native functions.
    /// An analysis that never runs the plan ([`AnalysisMode::Metadata`]) types a function without running
    /// it and asks nothing for it; the schema of a data source is asked for in both modes.
    pub(super) async fn authorize_client_sources(
        &self,
        env: &QueryEnv,
        analyzed: &mut AnalyzedPlan,
    ) -> Result<(), KrishivError> {
        // A session of built-ins only refuses the source as such (`analyze_in_keyed`).
        if env.refused.is_some() {
            return Ok(());
        }
        let calls = || {
            env.analysis.mode == AnalysisMode::Execute
                && krishiv_plan::client_function(analyzed.plan.root()).is_some()
        };
        if !env.catalog.loaded_client_code() && !calls() {
            return Ok(());
        }
        let securable = Securable::System(crate::auth::SYSTEM_UDF.to_owned());
        let r = authorize(
            &*env.analysis.policy,
            &self.state.principal,
            &securable,
            Privilege::Usage,
        )
        .await;
        crate::access::audit_read(self, env, r)?;
        let used = SecurableUse {
            securable,
            privilege: Privilege::Usage,
            columns: std::collections::BTreeSet::new(),
        };
        if !analyzed.securables.contains(&used) {
            analyzed.securables.push(used);
        }
        Ok(())
    }
}
