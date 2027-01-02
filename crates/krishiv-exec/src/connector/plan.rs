// SPDX-License-Identifier: Apache-2.0
//! The driver's planning of a plan's connector scans, before any task runs.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_plan::ReadSource;

use super::PlanHost;
use crate::context::QueryContext;
use crate::error::Result;
use crate::executor::Executor;
use crate::physical::{PhysNode, PhysicalPlan, PlannedConnectorScan, ScanId, ScanNode};
use crate::planner::TableProviderResolver;

/// The connector scans of `plan`, each once, in plan order.
fn connector_scans(plan: &PhysicalPlan) -> Vec<&ScanNode> {
    fn collect<'p>(node: &'p PhysNode, found: &mut Vec<&'p ScanNode>) {
        if let PhysNode::Scan(s) = node
            && matches!(s.scan.source, ReadSource::Connector { .. })
            && !found.iter().any(|f| f.id == s.id)
        {
            found.push(s);
        }
        for child in node.children() {
            collect(child, found);
        }
    }
    let mut found = Vec::new();
    for root in plan.roots() {
        collect(root, &mut found);
    }
    found
}

/// Asks the connector of every SDK connector scan of `plan` for its partitions, once per scan: the
/// pushdown the planner decided on is kept, and its answer and the partitions are what the tasks get
/// ([`assign_connector_splits`](crate::physical::assign_connector_splits)). It runs the connectors'
/// code and may wait on the network, so call it on an async task; the query's cancel ends the wait.
///
/// # Errors
/// The first connector's error; the cancellation error when the query is cancelled first;
/// `INTERNAL_ERROR` for a decided scan `tables` does not hold.
pub async fn plan_connector_scans(
    plan: &PhysicalPlan,
    tables: &dyn TableProviderResolver,
    query: &Arc<QueryContext>,
    executor: &Arc<dyn Executor>,
) -> Result<BTreeMap<ScanId, PlannedConnectorScan>> {
    let mut planned = BTreeMap::new();
    for s in connector_scans(plan) {
        let factory = match &s.decided {
            Some(decided) if !decided.is_undecided() => {
                tables.bound_scan(decided.id)?.read().await?
            }
            _ => tables.provider(&s.scan)?.scan()?,
        };
        let host = PlanHost::new(query, executor);
        planned.insert(s.id, factory.plan_splits(host, &s.projection).await?);
    }
    Ok(planned)
}
