// SPDX-License-Identifier: Apache-2.0
//! What an analyzed query records about the views it read: where each landed in the plan, the read report, and
//! the securables of the views themselves. Also the right to run a user's data source, asked at each read.

use krishiv_plan::analyzer::views::{MetricSource, ViewExpansion, locate_views, view_reads};
use krishiv_plan::analyzer::{Privilege, Securable, SecurableUse, TableIdent, authorize};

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
    /// `Usage` on `System("udf")` when the query `analyzed` reads a table over a user's data source: that
    /// source's code runs from physical planning on, also through a view made while the right still held.
    /// The use joins the securables, so a running stream asks it again between its epochs. Not in a read-only
    /// copy ([`Self::clone_read_only`]): it runs no stream, and a privilege that is no read in the list would
    /// have the read-only check of its statements ([`crate::Analysis::check_read_only`]) refuse the table.
    pub(super) async fn authorize_user_sources(
        &self,
        env: &QueryEnv,
        analyzed: &mut AnalyzedPlan,
    ) -> Result<(), KrishivError> {
        // A session of built-ins only refuses the source as such (`analyze_in_keyed`).
        if env.refused.is_some() || !env.catalog.loaded_user_code() {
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
        if self.state.mode.reads_only() && self.state.hides_history {
            return Ok(());
        }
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
