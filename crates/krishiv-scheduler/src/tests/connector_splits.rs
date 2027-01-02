// SPDX-License-Identifier: Apache-2.0
//! How the partitions of connector scans reach the tasks of a stage: dealt once each on the
//! streaming side, whole on a build side, and never planned by a task.
use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_exec::physical::{
    ConnectorPartition, HashJoinPlan, JoinDistribution, OpaqueBytes, PhysNode,
    PlannedConnectorScan, ScanId, ScanSplits, TaskSpec,
};

use super::{exchange, hash, plan, scan, schemas};
use crate::{ConnectorDealer, fragment, stage_tasks};

fn connector(id: u64) -> PhysNode {
    let mut node = scan(id);
    if let PhysNode::Scan(s) = &mut node {
        s.scan.source = krishiv_plan::ReadSource::connector("counting", BTreeMap::new());
    }
    node
}

/// A planned scan whose partitions are `[first]`, `[first + 1]`, and so on.
fn planned(first: u8, partitions: u8) -> PlannedConnectorScan {
    PlannedConnectorScan {
        decision: None,
        columns: vec!["id".to_owned()],
        shared: OpaqueBytes::from(vec![7]),
        partitions: (first..first + partitions)
            .map(|p| ConnectorPartition {
                bytes: OpaqueBytes::from(vec![p]),
                estimated_rows: None,
            })
            .collect(),
        deterministic: true,
    }
}

/// The first bytes of the partitions `task` reads of scan `id`; `None` without an entry.
fn read_by(task: &TaskSpec, id: u64) -> Option<Vec<u8>> {
    match task.scans.get(&ScanId(id))? {
        ScanSplits::Connector(splits) => Some(
            splits
                .partitions()
                .iter()
                .map(|p| p.bytes.as_slice()[0])
                .collect(),
        ),
        other => panic!("scan {id} got {other:?}"),
    }
}

fn tasks_of(root: PhysNode, dealer: &ConnectorDealer) -> Vec<TaskSpec> {
    let stages = fragment(&plan(exchange(1, root, hash())), &schemas(&[1])).unwrap();
    stage_tasks(&stages, 4, Some(dealer)).unwrap().remove(0)
}

fn dealer(scans: impl IntoIterator<Item = (u64, PlannedConnectorScan)>) -> ConnectorDealer {
    let scans = scans.into_iter().map(|(id, p)| (ScanId(id), p)).collect();
    ConnectorDealer::new(scans, None)
}

fn join(probe: PhysNode, build: PhysNode) -> PhysNode {
    PhysNode::HashJoin(HashJoinPlan {
        probe: Box::new(probe),
        build: Box::new(build),
        join_type: krishiv_exec::JoinType::Inner,
        probe_keys: vec![0],
        build_keys: vec![0],
        null_safe: vec![false],
        residual: None,
        single_match: false,
        distinct_build: false,
        runtime_filters: Vec::new(),
        distribution: JoinDistribution::Broadcast,
        select: None,
    })
}

/// A task without an entry would plan the scan itself and read every row again.
#[test]
fn with_fewer_partitions_than_tasks_each_is_read_once_and_every_task_has_an_entry() {
    let tasks = tasks_of(connector(1), &dealer([(1, planned(0, 2))]));
    assert_eq!(tasks.len(), 4);
    let mut read = Vec::new();
    for task in &tasks {
        read.extend(read_by(task, 1).expect("an entry, if an empty one"));
    }
    read.sort_unstable();
    assert_eq!(read, [0, 1]);
}

#[test]
fn a_build_side_is_read_whole_by_every_task() {
    let tasks = tasks_of(
        join(connector(1), connector(2)),
        &dealer([(1, planned(0, 6)), (2, planned(10, 3))]),
    );
    assert_eq!(tasks.len(), 4);
    let mut probe = Vec::new();
    for task in &tasks {
        assert_eq!(read_by(task, 2).unwrap(), [10, 11, 12]);
        probe.extend(read_by(task, 1).unwrap());
    }
    probe.sort_unstable();
    assert_eq!(probe, [0, 1, 2, 3, 4, 5]);
}

#[test]
fn a_connector_beside_another_source_is_read_whole_by_one_task() {
    let union = PhysNode::Union {
        inputs: vec![connector(1), scan(2)],
    };
    let tasks = tasks_of(union, &dealer([(1, planned(0, 3))]));
    assert_eq!(tasks.len(), 1);
    assert_eq!(read_by(&tasks[0], 1).unwrap(), [0, 1, 2]);
    assert!(!tasks[0].scans.contains_key(&ScanId(2)));
}

/// The scan plans itself, so a second task would read its rows again.
#[test]
fn a_scan_the_driver_did_not_plan_runs_in_one_task() {
    let tasks = tasks_of(connector(1), &dealer([]));
    assert_eq!(tasks.len(), 1);
    assert_eq!(read_by(&tasks[0], 1), None);
}

#[test]
fn a_stage_without_a_connector_is_dealt_by_the_other_dealer() {
    #[derive(Debug)]
    struct Two;
    impl crate::StageSplits for Two {
        fn splits(
            &self,
            _: &krishiv_exec::physical::PhysicalPlan,
            _: u32,
        ) -> Result<Option<Vec<BTreeMap<ScanId, ScanSplits>>>, krishiv_common::error::KrishivError>
        {
            let none = ScanSplits::Files {
                files: Arc::from(Vec::new()),
                partitions: Vec::new(),
            };
            Ok(Some(vec![BTreeMap::from([(ScanId(1), none)]); 2]))
        }
    }
    let both = ConnectorDealer::new(BTreeMap::new(), Some(Arc::new(Two)));
    assert_eq!(tasks_of(scan(1), &both).len(), 2);
    assert_eq!(tasks_of(scan(1), &dealer([])).len(), 1);
}
