// SPDX-License-Identifier: Apache-2.0
//! The type, condition and strategy hint of a join ([`PlanNode::Join`](super::PlanNode::Join)).

use std::sync::Arc;

use crate::{AttrId, BoundColumn, Expr};

/// Join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JoinKind {
    /// `INNER`.
    Inner,
    /// `LEFT OUTER`.
    LeftOuter,
    /// `RIGHT OUTER`.
    RightOuter,
    /// `FULL OUTER`.
    FullOuter,
    /// `LEFT SEMI`.
    LeftSemi,
    /// `LEFT ANTI`.
    LeftAnti,
    /// `CROSS`.
    Cross,
    /// Every left row plus a non-nullable boolean column (the attribute)
    /// that says whether the condition matched any right row. Spark's
    /// `ExistenceJoin(exists)`: how an `EXISTS` or `IN` subquery that is
    /// not a whole filter conjunct is evaluated.
    Existence(AttrId),
    /// `LEFT OUTER` that fails with `SCALAR_SUBQUERY_TOO_MANY_ROWS` when a
    /// left row matches more than one right row: how a correlated scalar
    /// subquery without an aggregate is evaluated (Spark's single join).
    Single,
    /// `[CROSS] JOIN LATERAL (q)`, an inner join whose right side reads the
    /// left side's columns. Unresolved plans only: Resolve reads the right
    /// side with the left side in scope and the subquery rewrite plans an
    /// ordinary [`JoinKind::Inner`] join.
    LateralInner,
    /// `LEFT JOIN LATERAL (q)`; unresolved plans only, like
    /// [`JoinKind::LateralInner`].
    LateralLeft,
}

impl JoinKind {
    /// The `exists` column an [`JoinKind::Existence`] join appends.
    #[must_use]
    pub fn existence_column(id: AttrId) -> BoundColumn {
        BoundColumn {
            id,
            name: "exists".to_owned(),
            data_type: krishiv_types::DataType::Boolean,
            nullable: false,
        }
    }
}

/// Join condition.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinCondition {
    /// No condition.
    None,
    /// `ON expr`.
    On(Arc<Expr>),
    /// `USING (columns)`.
    Using(Vec<String>),
    /// `NATURAL [INNER|LEFT|RIGHT|FULL] JOIN`: the analyzer replaces it by
    /// the `USING` join over the common column names (a cross join when
    /// there are none), so resolved plans never hold it.
    Natural,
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
