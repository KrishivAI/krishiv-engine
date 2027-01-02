// SPDX-License-Identifier: Apache-2.0
//! What an analyzed query records about the views it read: where each landed in the plan, the read report, and
//! the securables of the views themselves. Also the right to run a client's data source, asked at each read.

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
                whole: false,
            });
        }
    }
}

impl Session {
    /// `Usage` on `System("udf")` when the query `analyzed` runs a client's code: a Python or WebAssembly
    /// function it calls, or a client's data source it reads, whose code runs from physical planning on. Asked
    /// also for a call by name and through a view, both made while the right still held.
    /// A metadata analysis only types a function's call from its declared type, which needs no right: it asks
    /// for a data source alone, whose own code gave the schema. What plans such an analysis asks for the
    /// functions first (`authorize_planned_functions`).
    /// The use joins the securables, so a running stream asks it again between its epochs and
    /// [`crate::Analysis::check_read_only`] refuses the query. The embedder's own
    /// sources and native functions need no right ([`SourceCode`](crate::catalog::SourceCode)).
    pub(super) async fn authorize_client_code(
        &self,
        env: &QueryEnv,
        analyzed: &mut AnalyzedPlan,
    ) -> Result<(), KrishivError> {
        // A session of built-ins only refuses the source or function as such (`analyze_in_keyed`).
        if env.refused.is_some()
            || !(env.catalog.loaded_client_code()
                || (env.analysis.mode != AnalysisMode::Metadata
                    && krishiv_plan::runs_client_function(analyzed.plan.root())))
        {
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
            whole: false,
        };
        if !analyzed.securables.contains(&used) {
            analyzed.securables.push(used);
        }
        Ok(())
    }
}
