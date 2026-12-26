// SPDX-License-Identifier: Apache-2.0
//! The operation of a set operator and the strategy a join hint asks for.

/// The operation of a [`PlanNode::SetOp`](super::PlanNode::SetOp).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOperation {
    /// `INTERSECT`: the left rows the right input has too.
    Intersect,
    /// `EXCEPT` / `MINUS`: the left rows the right input lacks.
    Except,
}

impl SetOperation {
    /// The SQL keyword, as Spark's errors name the operator.
    #[must_use]
    pub fn sql(self, all: bool) -> &'static str {
        match (self, all) {
            (Self::Intersect, false) => "INTERSECT",
            (Self::Intersect, true) => "INTERSECT ALL",
            (Self::Except, false) => "EXCEPT",
            (Self::Except, true) => "EXCEPT ALL",
        }
    }
}

/// A join strategy hint (`BROADCAST`, `MERGE`, `SHUFFLE_HASH`,
/// `SHUFFLE_REPLICATE_NL`), in Spark's precedence order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum JoinStrategy {
    /// `BROADCAST`, `BROADCASTJOIN`, `MAPJOIN`: build a hash table (or a
    /// nested-loop build) from this side.
    Broadcast,
    /// `MERGE`, `SHUFFLE_MERGE`, `MERGEJOIN`: a sort-merge join.
    ShuffleMerge,
    /// `SHUFFLE_HASH`: a hash join building this side.
    ShuffleHash,
    /// `SHUFFLE_REPLICATE_NL`: a nested-loop join over every pair of rows
    /// (inner joins only).
    ShuffleReplicateNl,
}

impl JoinStrategy {
    /// The strategy a hint name stands for (case-insensitive).
    #[must_use]
    pub fn from_hint(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "BROADCAST" | "BROADCASTJOIN" | "MAPJOIN" => Some(Self::Broadcast),
            "MERGE" | "SHUFFLE_MERGE" | "MERGEJOIN" => Some(Self::ShuffleMerge),
            "SHUFFLE_HASH" => Some(Self::ShuffleHash),
            "SHUFFLE_REPLICATE_NL" => Some(Self::ShuffleReplicateNl),
            _ => None,
        }
    }

    /// Spark's display name (`HintInfo` prints `(strategy=<name>)`).
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Broadcast => "broadcast",
            Self::ShuffleMerge => "merge",
            Self::ShuffleHash => "shuffle_hash",
            Self::ShuffleReplicateNl => "shuffle_replicate_nl",
        }
    }
}
