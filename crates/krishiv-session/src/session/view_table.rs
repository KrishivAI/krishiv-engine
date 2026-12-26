// SPDX-License-Identifier: Apache-2.0
//! What an analyzed query records about the views it read: where each landed in the plan, the read report, and
//! the securables of the views themselves.

use krishiv_plan::analyzer::views::{MetricSource, ViewExpansion, locate_views, view_reads};
use krishiv_plan::analyzer::{Securable, SecurableUse, TableIdent};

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
