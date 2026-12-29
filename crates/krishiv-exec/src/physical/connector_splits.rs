// SPDX-License-Identifier: Apache-2.0
//! The splits of an SDK connector's scan as task data: the pushdown decision
//! and the partitions the driver got from the connector, and this task's share
//! of them.
//!
//! The driver asks a connector `push_filters` and `plan_scan` once per scan
//! ([`ScanPushdown::plan_splits`](crate::operators::ScanPushdown::plan_splits));
//! a task that has [`ConnectorSplits`] for a scan asks neither, so the tasks of
//! a stage, and every attempt of one task, read one answer. They are not part
//! of the plan: the pushdown state may hold what the connector read from its
//! options, and no such value may be in a plan's bytes, its EXPLAIN or a log.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::splits::{ScanSplits, deal_ranges};
use super::{PhysNode, PhysicalPlan, ScanId};
use crate::error::{Result, internal};

/// Bytes only their connector reads: a pushdown state, a partition, a commit
/// message. They may hold secrets, so `Debug` prints the length and nothing
/// writes them to a spill file.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OpaqueBytes(Arc<[u8]>);

impl OpaqueBytes {
    /// The bytes, for the connector.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    /// The number of bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<u8>> for OpaqueBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes.into())
    }
}

// The last holder zeroes the bytes before they are freed.
impl Drop for OpaqueBytes {
    fn drop(&mut self) {
        if let Some(bytes) = Arc::get_mut(&mut self.0) {
            bytes.fill(0);
            std::hint::black_box(bytes);
        }
    }
}

impl std::fmt::Debug for OpaqueBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OpaqueBytes({} bytes)", self.0.len())
    }
}

/// What the connector answered when the driver offered it the query's
/// conjuncts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PushdownDecision {
    /// For each offered conjunct, whether the connector filters by it.
    pub pushed: Vec<bool>,
    /// The connector's own form of what it took.
    pub state: OpaqueBytes,
    /// Whether the connector may still stop at the scan's limit.
    pub limit_ok: bool,
}

/// One partition of a planned connector scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorPartition {
    /// The connector's description of it.
    pub bytes: OpaqueBytes,
    /// Its rows, if the connector knows them.
    pub estimated_rows: Option<u64>,
}

/// A connector scan as the driver planned it, before it is dealt to tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedConnectorScan {
    /// The connector's answer to the offered conjuncts; `None` when the query
    /// had none for this scan and the connector was not asked.
    pub decision: Option<PushdownDecision>,
    /// The columns the partitions were planned for, in scan order.
    pub columns: Vec<String>,
    /// What every partition of the scan shares.
    pub shared: OpaqueBytes,
    /// The partitions, in the connector's order.
    pub partitions: Vec<ConnectorPartition>,
    /// Whether reading a partition again gives the same rows.
    pub deterministic: bool,
}

/// What one task reads of a connector's scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectorSplits {
    /// See [`PlannedConnectorScan::decision`].
    decision: Option<PushdownDecision>,
    columns: Vec<String>,
    shared: OpaqueBytes,
    /// Index of the first partition in the whole scan's list.
    first: usize,
    partitions: Vec<ConnectorPartition>,
    deterministic: bool,
}

impl ConnectorSplits {
    /// The connector's answer to the offered conjuncts, if it was asked.
    #[must_use]
    pub fn decision(&self) -> Option<&PushdownDecision> {
        self.decision.as_ref()
    }

    /// What every partition of the scan shares.
    #[must_use]
    pub fn shared(&self) -> &OpaqueBytes {
        &self.shared
    }

    /// The task's partitions. None means that the task reads nothing, never
    /// that it reads the whole scan.
    #[must_use]
    pub fn partitions(&self) -> &[ConnectorPartition] {
        &self.partitions
    }

    /// The position of the task's first partition in the scan's list.
    #[must_use]
    pub fn first(&self) -> usize {
        self.first
    }

    /// Whether reading a partition again gives the same rows.
    #[must_use]
    pub fn deterministic(&self) -> bool {
        self.deterministic
    }

    /// Checks that the task's scan reads the columns the driver planned the
    /// partitions for: anything else is another plan's splits.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the columns differ.
    pub fn check_columns<'a>(&self, columns: impl Iterator<Item = &'a str>) -> Result<()> {
        if columns.eq(self.columns.iter().map(String::as_str)) {
            Ok(())
        } else {
            Err(internal(
                "a connector scan does not read the columns its partitions were planned for"
                    .to_owned(),
            ))
        }
    }
}

/// Deals the partitions of `planned` to `tasks` tasks in contiguous ranges, by
/// [`deal_ranges`]: the same scan gives the same assignment, so a retried task
/// reads the same partitions. A task without a partition gets an entry without
/// one, since a scan with no entry at all plans itself whole.
#[must_use]
pub fn assign_connector_splits(
    planned: &PlannedConnectorScan,
    tasks: usize,
) -> Vec<Arc<ConnectorSplits>> {
    deal_ranges(planned.partitions.len(), tasks)
        .into_iter()
        .map(|range| {
            Arc::new(ConnectorSplits {
                decision: planned.decision.clone(),
                columns: planned.columns.clone(),
                shared: planned.shared.clone(),
                first: range.start,
                partitions: planned
                    .partitions
                    .get(range)
                    .map(<[_]>::to_vec)
                    .unwrap_or_default(),
                deterministic: planned.deterministic,
            })
        })
        .collect()
}

/// Every planned connector scan of `plan` with all its partitions, subquery
/// and shared plans included: what a task that reads such a scan whole gets.
#[must_use]
pub fn whole_connector_splits(
    plan: &PhysicalPlan,
    planned: &BTreeMap<ScanId, PlannedConnectorScan>,
) -> BTreeMap<ScanId, ScanSplits> {
    fn collect(
        node: &PhysNode,
        planned: &BTreeMap<ScanId, PlannedConnectorScan>,
        out: &mut BTreeMap<ScanId, ScanSplits>,
    ) {
        if let PhysNode::Scan(s) = node
            && let Some(scan) = planned.get(&s.id)
            && let Some(all) = assign_connector_splits(scan, 1).into_iter().next()
        {
            out.insert(s.id, ScanSplits::Connector(all));
        }
        for child in node.children() {
            collect(child, planned, out);
        }
    }
    let mut out = BTreeMap::new();
    for root in plan.roots() {
        collect(root, planned, &mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planned(partitions: u8) -> PlannedConnectorScan {
        PlannedConnectorScan {
            decision: Some(PushdownDecision {
                pushed: vec![true],
                state: b"canary-state".to_vec().into(),
                limit_ok: false,
            }),
            columns: vec!["a".to_owned(), "b".to_owned()],
            shared: b"canary-shared".to_vec().into(),
            partitions: (0..partitions)
                .map(|p| ConnectorPartition {
                    bytes: vec![p; 3].into(),
                    estimated_rows: None,
                })
                .collect(),
            deterministic: true,
        }
    }

    #[test]
    fn every_partition_is_dealt_once_in_order() {
        for (partitions, tasks) in [(0, 3), (1, 4), (3, 3), (10, 4)] {
            let planned = planned(partitions);
            let dealt = assign_connector_splits(&planned, tasks);
            assert_eq!(dealt.len(), tasks);
            let mut seen = Vec::new();
            for d in &dealt {
                if !d.partitions().is_empty() {
                    assert_eq!(d.first(), seen.len());
                }
                seen.extend(d.partitions().iter().cloned());
            }
            assert_eq!(seen, planned.partitions, "{partitions} over {tasks}");
        }
    }

    #[test]
    fn a_task_without_partitions_has_an_empty_entry() {
        let dealt = assign_connector_splits(&planned(1), 3);
        assert_eq!(
            dealt.iter().filter(|d| d.partitions().is_empty()).count(),
            2
        );
        assert!(dealt.iter().all(|d| d.decision().is_some()));
    }

    #[test]
    fn debug_shows_no_bytes() {
        let dealt = assign_connector_splits(&planned(1), 1);
        let text = format!("{dealt:?} {:?}", planned(1));
        assert!(!text.contains("canary"), "{text}");
        // The bytes as a list of numbers would leak them as well.
        assert!(!text.contains("99, 97, 110"), "{text}");
        assert!(text.contains("OpaqueBytes(12 bytes)"), "{text}");
    }

    #[test]
    fn splits_of_other_columns_are_refused() {
        let dealt = assign_connector_splits(&planned(1), 1);
        assert!(dealt[0].check_columns(["a", "b"].into_iter()).is_ok());
        for other in [vec!["a"], vec!["b", "a"], vec!["a", "b", "c"]] {
            assert!(dealt[0].check_columns(other.into_iter()).is_err());
        }
    }
}
