// SPDX-License-Identifier: Apache-2.0

//! The scans of a plan's streaming pipeline, which tasks split.

use krishiv_exec::physical::PhysNode;

/// The scans of the streaming pipeline of `root`: those a task splits.
/// Joins contribute only their probe side and nodes only their streaming
/// input; subquery plans and join builds read whole (no entry), so tasks
/// join probe shares against full builds and evaluate subqueries over full
/// inputs.
pub(super) fn streaming_leaves(root: &PhysNode) -> (Vec<&krishiv_exec::physical::ScanNode>, bool) {
    #[derive(Default)]
    struct Leaves<'a> {
        scans: Vec<&'a krishiv_exec::physical::ScanNode>,
        range: bool,
    }
    fn go<'a>(node: &'a PhysNode, out: &mut Leaves<'a>) {
        match node {
            PhysNode::Scan(scan) => out.scans.push(scan),
            PhysNode::OneRow
            | PhysNode::SharedRead { .. }
            | PhysNode::LoopRef { .. }
            | PhysNode::ExchangeSource { .. }
            | PhysNode::StreamExchangeSource { .. }
            | PhysNode::UnmatchedBuild(_)
            // An incremental plan's stream nodes run in krishiv-stream, never as split batch tasks (batch
            // instantiation refuses them), so they add no split leaves.
            | PhysNode::StreamDeltaScan(_)
            | PhysNode::StreamDeltaJoin(_)
            | PhysNode::StreamMatchJoin(_)
            | PhysNode::StreamAsOfJoin(_)
            | PhysNode::StreamDeltaLoop(_)
            | PhysNode::StreamSymmetricJoin(_)
            | PhysNode::StreamDedup(_)
            | PhysNode::StreamLimit(_)
            | PhysNode::StreamWatermark(_)
            | PhysNode::StreamTopN(_)
            | PhysNode::StreamWindow(_)
            | PhysNode::StreamIncAggregate(_)
            | PhysNode::StreamDistinct(_)
            | PhysNode::StreamRecomputeGroups(_)
            | PhysNode::StreamSource(_) => {}
            PhysNode::UnionLoop {
                anchor, recursive, ..
            } => {
                go(anchor, out);
                go(recursive, out);
            }
            PhysNode::Range(_) => out.range = true,
            PhysNode::Filter { input, .. }
            | PhysNode::Project { input, .. }
            | PhysNode::ReplicateRows { input, .. }
            | PhysNode::Sample { input, .. }
            | PhysNode::CollectMetrics { input, .. }
            | PhysNode::Generate { input, .. }
            | PhysNode::Expand { input, .. }
            | PhysNode::Limit { input, .. }
            | PhysNode::Tail { input, .. }
            | PhysNode::Sort { input, .. }
            | PhysNode::TopN { input, .. }
            | PhysNode::LateFetch { input, .. }
            | PhysNode::Window { input, .. }
            | PhysNode::WindowGroupLimit { input, .. }
            | PhysNode::Aggregate { input, .. }
            | PhysNode::PythonEval { input, .. }
            | PhysNode::PythonMap { input, .. }
            | PhysNode::PythonGroupMap { input, .. }
            | PhysNode::PythonCoGroupMap { input, .. }
            | PhysNode::PythonUdtf { input, .. }
            | PhysNode::PythonAggregate { input, .. }
            | PhysNode::WriteFiles { input, .. }
            | PhysNode::TableWrite { input, .. } => go(input, out),
            PhysNode::Exchange(e) => go(&e.input, out),
            PhysNode::StreamExchange(e) => go(&e.input, out),
            PhysNode::StreamLookupJoin(j) => go(&j.input, out),
            PhysNode::HashJoin(join) => go(&join.probe, out),
            PhysNode::SortMergeJoin(join) => go(&join.probe, out),
            PhysNode::NestedLoopJoin(join) => go(&join.probe, out),
            PhysNode::Union { inputs } => {
                for input in inputs {
                    go(input, out);
                }
            }
        }
    }
    let mut out = Leaves::default();
    go(root, &mut out);
    (out.scans, out.range)
}
