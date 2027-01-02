// SPDX-License-Identifier: Apache-2.0
//! [`ConnectorDealer`]: a [`StageSplits`] that deals the partitions of SDK
//! connector scans, which the driver planned before the first task
//! ([`plan_connector_scans`](krishiv_exec::connector::plan_connector_scans)).
//!
//! No task asks a connector for partitions or offers it a filter: a second
//! answer could differ from the first and lose or repeat rows. So every
//! connector scan of a stage has an entry in every task. A stage whose
//! streaming scans are all connectors deals them out; any other connector
//! scan (a build side, a subquery's plan, a stage of one task) is read whole
//! from the same planned partitions.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysicalPlan, PlannedConnectorScan, ScanId, ScanSplits, assign_connector_splits,
    whole_connector_splits,
};
use krishiv_plan::ReadSource;

use crate::fragment::streaming_scans;
use crate::stages::StageSplits;

/// Deals planned connector scans to tasks, and every other scan through an
/// inner dealer (see the module docs).
#[derive(Debug, Clone)]
pub struct ConnectorDealer {
    planned: BTreeMap<ScanId, PlannedConnectorScan>,
    others: Option<Arc<dyn StageSplits>>,
}

impl ConnectorDealer {
    /// A dealer of `planned`; a stage that streams no connector scan is
    /// dealt by `others`.
    #[must_use]
    pub fn new(
        planned: BTreeMap<ScanId, PlannedConnectorScan>,
        others: Option<Arc<dyn StageSplits>>,
    ) -> Self {
        Self { planned, others }
    }
}

impl StageSplits for ConnectorDealer {
    fn splits(
        &self,
        fragment: &PhysicalPlan,
        tasks: u32,
    ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, KrishivError> {
        let scans = streaming_scans(fragment.root());
        let connectors = scans
            .iter()
            .filter(|s| matches!(s.scan.source, ReadSource::Connector { .. }))
            .count();
        if connectors == 0 {
            return match &self.others {
                Some(others) => others.splits(fragment, tasks),
                None => Ok(None),
            };
        }
        // Connectors beside other sources (a union without an exchange): one
        // task reads the stage.
        if connectors < scans.len() {
            return Ok(None);
        }
        let tasks = usize::try_from(tasks).unwrap_or(usize::MAX);
        let mut out = vec![BTreeMap::new(); tasks];
        for scan in scans {
            // Not planned: the scan plans itself, so only one task may.
            let Some(planned) = self.planned.get(&scan.id) else {
                return Ok(None);
            };
            for (task, splits) in out.iter_mut().zip(assign_connector_splits(planned, tasks)) {
                task.insert(scan.id, ScanSplits::Connector(splits));
            }
        }
        Ok(Some(out))
    }

    fn whole(&self, fragment: &PhysicalPlan) -> BTreeMap<ScanId, ScanSplits> {
        let mut out = self
            .others
            .as_ref()
            .map(|others| others.whole(fragment))
            .unwrap_or_default();
        out.extend(whole_connector_splits(fragment, &self.planned));
        out
    }
}
