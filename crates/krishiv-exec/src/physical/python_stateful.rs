// SPDX-License-Identifier: Apache-2.0
//! The plan of stateful Python ([`PhysNode::PythonStateful`], design 0.4-T033): one node for a batch
//! query, which runs it as a grouped map, and for a streaming query, which `krishiv-stream` lowers to its
//! stateful operator.

use krishiv_plan::StatefulKind;
use krishiv_plan::analyzer::OutputMode;

use super::{PhysNode, PythonRelationPlan};

/// A [`PhysNode::PythonStateful`].
///
/// In a batch query `input` is clustered by `keys` and sorted by them (one partition without keys). In a
/// streaming query it is neither: the operator that owns the state groups the rows.
#[derive(Debug, Clone, PartialEq)]
pub struct PythonStatefulPlan {
    /// The input.
    pub input: Box<PhysNode>,
    /// The columns of `input` its rows are grouped by. The values the UDF gets as the key are the first
    /// columns of each frame side, as many as these: a collated key is grouped by another column.
    pub keys: Vec<usize>,
    /// The rows the state starts from.
    pub initial_state: Option<PythonInitialState>,
    /// The UDF and its declared result. The frame sides are the initial state's, if there is one, then the
    /// input's.
    pub udf: PythonRelationPlan,
    /// The output mode the call names.
    pub output_mode: OutputMode,
    /// The API the UDF is written for.
    pub kind: StatefulKind,
    /// The column of `input` with the event time of a streaming query, a timestamp; `None` when its input has no
    /// watermark.
    pub event_time: Option<usize>,
}

/// Where a [`PythonStatefulPlan`] reads its initial state.
#[derive(Debug, Clone, PartialEq)]
pub enum PythonInitialState {
    /// Among the rows of the input, as a cogroup's left relation (batch): each row has the columns of the
    /// other relation null, and a key's initial state comes before its input.
    Merged {
        /// The column (`INT`, 0 the initial state, 1 the input) naming each row's relation.
        side: usize,
    },
    /// In a plan of its own (streaming), which is read once, when the query starts.
    Apart {
        /// The relation.
        input: Box<PhysNode>,
        /// Its key columns.
        keys: Vec<usize>,
        /// Its columns, which [`PhysicalPlan::initial_state`](super::PhysicalPlan::initial_state) checks a run
        /// against.
        schema: arrow_schema::SchemaRef,
    },
}

impl PythonStatefulPlan {
    /// The plans this node reads.
    pub(super) fn children(&self) -> Vec<&PhysNode> {
        let initial = match &self.initial_state {
            Some(PythonInitialState::Apart { input, .. }) => Some(input.as_ref()),
            Some(PythonInitialState::Merged { .. }) | None => None,
        };
        std::iter::once(self.input.as_ref())
            .chain(initial)
            .collect()
    }

    /// [`Self::children`], mutable.
    pub(super) fn children_mut(&mut self) -> Vec<&mut PhysNode> {
        let initial = match &mut self.initial_state {
            Some(PythonInitialState::Apart { input, .. }) => Some(input.as_mut()),
            Some(PythonInitialState::Merged { .. }) | None => None,
        };
        std::iter::once(self.input.as_mut())
            .chain(initial)
            .collect()
    }
}
