// SPDX-License-Identifier: Apache-2.0
//! Which partition indexes the nodes of a task's fragment see ([`TaskPartitions`]): the stage's, but for a subquery's
//! plan and a sample of dealt files.

use super::*;

impl Instantiation<'_> {
    /// The plan of a subquery. Every task of the stage runs it and must read the same value from it, so its functions
    /// see the partitions of a plan run by one task: `(SELECT rand())` is one value for the whole query.
    pub(super) fn subquery_plan(&mut self, plan: &PhysNode) -> Result<Built> {
        let task = std::mem::replace(&mut self.env.task, TaskPartitions::WHOLE);
        let built = self.node(plan);
        self.env.task = task;
        built
    }

    /// The partitions a sample of `input` draws for. A dealt file scan already tags its batches with the file
    /// partition's index in the whole scan ([`ScanSplits::Files`]), Spark's partition index: a sample of its rows
    /// keeps the rows one task would keep.
    pub(super) fn sample_partitions(&self, input: &PhysNode) -> TaskPartitions {
        match sampled_scan(input).and_then(|id| self.task.scans.get(&id)) {
            Some(ScanSplits::Files { .. }) => TaskPartitions::WHOLE,
            _ => self.env.task,
        }
    }
}

/// The one scan `input` reads through nodes that keep each batch's split (as [`sampled_scans`]). Above a union the
/// branches' indexes follow one another in the task, so they are not the scans' own.
fn sampled_scan(input: &PhysNode) -> Option<ScanId> {
    match input {
        PhysNode::Scan(s) => Some(s.id),
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::ReplicateRows { input, .. }
        | PhysNode::Sample { input, .. } => sampled_scan(input),
        _ => None,
    }
}
