// SPDX-License-Identifier: Apache-2.0
//! The shape of a Python relation node: how its input reaches its tasks.

#[cfg(doc)]
use super::Frame;

/// How a relation node's input reaches its tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelationShape {
    /// Every row of the partition, in batches, then [`Frame::End`]
    /// (`mapInPandas`, `mapInArrow`).
    Map,
    /// Groups of equal `keys` (input columns), each ended by
    /// [`Frame::EndGroup`]; no keys is one group.
    Grouped {
        /// The key columns.
        keys: Vec<usize>,
    },
    /// Two relations in one stream sorted by `keys` then the `side` column
    /// (0 left, 1 right): per key, the left rows then the right rows.
    CoGrouped {
        /// The key columns.
        keys: Vec<usize>,
        /// The column (`INT`) naming each row's relation.
        side: usize,
    },
    /// As [`Self::Grouped`]; each lane's task yields one value per group,
    /// and the output is the values of `key_values` in the group's first
    /// row, then one column per lane.
    Aggregate {
        /// The columns groups are compared by (a collated key's comparison
        /// key).
        keys: Vec<usize>,
        /// The key columns the output shows, as many as `keys`.
        key_values: Vec<usize>,
    },
    /// Each lane's task yields one value per input row, in input order, in
    /// batches of any size: the output is every input column, then one
    /// column per lane (Spark's window aggregate and scalar iterator kinds,
    /// whose JVM side queues the input rows and joins each with its result:
    /// `ArrowWindowPythonEvaluatorFactory.scala` L235-390,
    /// `EvalPythonEvaluatorFactory` at v4.2.0). With `keys`, groups of equal
    /// keys each ended by [`Frame::EndGroup`] (a window's partitions; no keys
    /// is one group); without, the partition's batches then [`Frame::End`]
    /// (a scalar iterator).
    Aligned {
        /// The group key columns, if the rows come in groups.
        keys: Option<Vec<usize>>,
    },
}

impl RelationShape {
    pub(super) fn keys(&self) -> Option<&[usize]> {
        match self {
            Self::Map => None,
            Self::Grouped { keys }
            | Self::CoGrouped { keys, .. }
            | Self::Aggregate { keys, .. } => Some(keys),
            Self::Aligned { keys } => keys.as_deref(),
        }
    }

    /// Whether each lane yields values the sink joins with rows it keeps
    /// (`pair.rs`): one per group, or one per row.
    pub(super) fn paired(&self) -> bool {
        matches!(self, Self::Aggregate { .. } | Self::Aligned { .. })
    }

    /// What one value of a paired lane stands for, in errors.
    pub(super) fn unit(&self) -> &'static str {
        if matches!(self, Self::Aligned { .. }) {
            "row"
        } else {
            "group"
        }
    }
}
