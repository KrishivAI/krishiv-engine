// SPDX-License-Identifier: Apache-2.0
//! The child walk of a [`PhysNode`]: its inputs in order, shared and mutable.

use super::PhysNode;

impl PhysNode {
    /// The plans this node reads: its inputs, then the subqueries it runs
    /// first.
    pub fn children(&self) -> Vec<&PhysNode> {
        match self {
            Self::Scan(_)
            | Self::OneRow
            | Self::Range(_)
            | Self::SharedRead { .. }
            | Self::ExchangeSource { .. }
            | Self::UnmatchedBuild(_)
            | Self::StreamExchangeSource { .. }
            | Self::LoopRef { .. }
            | Self::StreamDeltaScan(_)
            | Self::StreamSource(_) => Vec::new(),
            Self::Filter {
                input, subqueries, ..
            }
            | Self::Project {
                input, subqueries, ..
            }
            | Self::Expand {
                input, subqueries, ..
            }
            | Self::ReplicateRows {
                input, subqueries, ..
            }
            | Self::Generate {
                input, subqueries, ..
            } => std::iter::once(input.as_ref())
                .chain(subqueries.iter().map(|s| &s.plan))
                .collect(),
            Self::Limit { input, .. }
            | Self::Tail { input, .. }
            | Self::Sample { input, .. }
            | Self::Sort { input, .. }
            | Self::TopN { input, .. }
            | Self::LateFetch { input, .. }
            | Self::Window { input, .. }
            | Self::WindowGroupLimit { input, .. }
            | Self::Aggregate { input, .. }
            | Self::PythonEval { input, .. }
            | Self::CollectMetrics { input, .. }
            | Self::PythonMap { input, .. }
            | Self::PythonGroupMap { input, .. }
            | Self::PythonCoGroupMap { input, .. }
            | Self::PythonUdtf { input, .. }
            | Self::PythonAggregate { input, .. }
            | Self::WriteFiles { input, .. }
            | Self::TableWrite { input, .. } => vec![input.as_ref()],
            Self::Exchange(e) => vec![e.input.as_ref()],
            Self::StreamExchange(e) => vec![e.input.as_ref()],
            Self::HashJoin(j) => vec![j.probe.as_ref(), j.build.as_ref()],
            Self::SortMergeJoin(j) => vec![j.probe.as_ref(), j.build.as_ref()],
            Self::NestedLoopJoin(j) => vec![j.probe.as_ref(), j.build.as_ref()],
            Self::Union { inputs } => inputs.iter().collect(),
            Self::UnionLoop {
                anchor, recursive, ..
            } => vec![anchor.as_ref(), recursive.as_ref()],
            Self::StreamDeltaJoin(j) => j.inputs.iter().map(|i| &i.input).collect(),
            Self::StreamMatchJoin(j) => j.inputs.iter().map(|i| &i.input).collect(),
            Self::StreamAsOfJoin(j) => j.inputs.iter().map(|i| &i.input).collect(),
            Self::StreamDeltaLoop(l) => l.inputs.iter().chain([l.term.as_ref()]).collect(),
            Self::StreamSymmetricJoin(j) => vec![j.left.input.as_ref(), j.right.input.as_ref()],
            Self::StreamDedup(d) => vec![d.input.as_ref()],
            Self::StreamLimit(l) => vec![l.input.as_ref()],
            Self::StreamWatermark(w) => vec![w.input.as_ref()],
            Self::StreamTopN(t) => vec![t.input.as_ref()],
            Self::StreamWindow(w) => vec![w.input.as_ref()],
            Self::StreamIncAggregate(a) | Self::StreamRecomputeGroups(a) => vec![a.input.as_ref()],
            Self::StreamDistinct(d) => vec![d.input.as_ref()],
            Self::StreamLookupJoin(j) => vec![j.input.as_ref()],
        }
    }

    /// The plan of an observation's metrics (`CollectMetrics`): plain data
    /// that is not a child (it reads no relation), listed for the codec and
    /// the feature scan.
    #[must_use]
    #[doc(hidden)]
    pub fn measure(&self) -> Option<&PhysNode> {
        match self {
            Self::CollectMetrics { measure, .. } => Some(measure),
            _ => None,
        }
    }

    /// [`Self::children`], mutable.
    pub fn children_mut(&mut self) -> Vec<&mut PhysNode> {
        match self {
            Self::Scan(_)
            | Self::OneRow
            | Self::Range(_)
            | Self::SharedRead { .. }
            | Self::ExchangeSource { .. }
            | Self::UnmatchedBuild(_)
            | Self::StreamExchangeSource { .. }
            | Self::LoopRef { .. }
            | Self::StreamDeltaScan(_)
            | Self::StreamSource(_) => Vec::new(),
            Self::Filter {
                input, subqueries, ..
            }
            | Self::Project {
                input, subqueries, ..
            }
            | Self::Expand {
                input, subqueries, ..
            }
            | Self::ReplicateRows {
                input, subqueries, ..
            }
            | Self::Generate {
                input, subqueries, ..
            } => std::iter::once(input.as_mut())
                .chain(subqueries.iter_mut().map(|s| &mut s.plan))
                .collect(),
            Self::Limit { input, .. }
            | Self::Tail { input, .. }
            | Self::Sample { input, .. }
            | Self::Sort { input, .. }
            | Self::TopN { input, .. }
            | Self::LateFetch { input, .. }
            | Self::Window { input, .. }
            | Self::WindowGroupLimit { input, .. }
            | Self::Aggregate { input, .. }
            | Self::PythonEval { input, .. }
            | Self::CollectMetrics { input, .. }
            | Self::PythonMap { input, .. }
            | Self::PythonGroupMap { input, .. }
            | Self::PythonCoGroupMap { input, .. }
            | Self::PythonUdtf { input, .. }
            | Self::PythonAggregate { input, .. }
            | Self::WriteFiles { input, .. }
            | Self::TableWrite { input, .. } => vec![input.as_mut()],
            Self::Exchange(e) => vec![e.input.as_mut()],
            Self::StreamExchange(e) => vec![e.input.as_mut()],
            Self::HashJoin(j) => vec![j.probe.as_mut(), j.build.as_mut()],
            Self::SortMergeJoin(j) => vec![j.probe.as_mut(), j.build.as_mut()],
            Self::NestedLoopJoin(j) => vec![j.probe.as_mut(), j.build.as_mut()],
            Self::Union { inputs } => inputs.iter_mut().collect(),
            Self::UnionLoop {
                anchor, recursive, ..
            } => vec![anchor.as_mut(), recursive.as_mut()],
            Self::StreamDeltaJoin(j) => j.inputs.iter_mut().map(|i| &mut i.input).collect(),
            Self::StreamMatchJoin(j) => j.inputs.iter_mut().map(|i| &mut i.input).collect(),
            Self::StreamAsOfJoin(j) => j.inputs.iter_mut().map(|i| &mut i.input).collect(),
            Self::StreamDeltaLoop(l) => l.inputs.iter_mut().chain([l.term.as_mut()]).collect(),
            Self::StreamSymmetricJoin(j) => vec![j.left.input.as_mut(), j.right.input.as_mut()],
            Self::StreamDedup(d) => vec![d.input.as_mut()],
            Self::StreamLimit(l) => vec![l.input.as_mut()],
            Self::StreamWatermark(w) => vec![w.input.as_mut()],
            Self::StreamTopN(t) => vec![t.input.as_mut()],
            Self::StreamWindow(w) => vec![w.input.as_mut()],
            Self::StreamIncAggregate(a) | Self::StreamRecomputeGroups(a) => vec![a.input.as_mut()],
            Self::StreamDistinct(d) => vec![d.input.as_mut()],
            Self::StreamLookupJoin(j) => vec![j.input.as_mut()],
        }
    }
}
