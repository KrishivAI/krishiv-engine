// SPDX-License-Identifier: Apache-2.0
//! The vector top-k request a planner offers a scan (ADR 0047, design
//! `P3-T078-vector-index-pushdown.md`).
//!
//! `ORDER BY vector_l2_distance(v, <constant>) LIMIT k` over a table with a
//! vector index needs only the rows near the constant. The scan never ranks
//! rows for the query: it returns *candidates*, and the plan keeps its exact
//! distance projection and top-N above it. So an index changes how many rows
//! are read, never the arithmetic of the answer.

use krishiv_io::ColumnPath;
use krishiv_kernels::SparkVersion;

/// The function that ranks the rows (Spark 4.2's vector functions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum VectorMetric {
    /// `vector_l2_distance`: the Euclidean distance (not squared).
    L2,
    /// `vector_cosine_similarity`: greater is nearer.
    Cosine,
    /// `vector_inner_product`: greater is nearer.
    InnerProduct,
}

impl VectorMetric {
    /// The short name `EXPLAIN` prints.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::L2 => "l2",
            Self::Cosine => "cosine",
            Self::InnerProduct => "inner product",
        }
    }
}

/// Which end of the ranking the query keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RankOrder {
    /// `ORDER BY ... ASC`: the smallest values first.
    Smallest,
    /// `ORDER BY ... DESC`: the greatest values first.
    Greatest,
}

/// What the `APPROX_NEAREST` hint of a query allows.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct ApproxOptions {
    /// The share of the true nearest rows the query asks for, in `(0, 1]`;
    /// `None` leaves it to the source.
    pub target_recall: Option<f64>,
}

/// A query's top-k by vector distance, as a scan sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorTopK {
    /// The table's `ARRAY<FLOAT>` column.
    pub column: ColumnPath,
    /// The constant vector: not empty, every element finite.
    pub query: Vec<f32>,
    /// The ranking function.
    pub metric: VectorMetric,
    /// The end of the ranking the query keeps.
    pub order: RankOrder,
    /// How many rows the query keeps, its `OFFSET` included. Never 0.
    pub k: u64,
    /// Whether rows without a distance (a NULL vector or element, a zero
    /// vector under [`VectorMetric::Cosine`]) rank before all others.
    pub nulls_first: bool,
    /// The Spark release whose arithmetic the query's distances follow.
    pub profile: SparkVersion,
    /// Set when the query allows missing rows. Without it a scan may only
    /// return a superset.
    pub approximate: Option<ApproxOptions>,
}

/// How a scan can serve a [`VectorTopK`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum VectorTopKSupport {
    /// It cannot: the planner sorts every row.
    Unsupported,
    /// The rows returned are sure to contain the query's first `k`.
    ///
    /// The rank is Spark's full order of the distance: rows without a
    /// distance at the end [`VectorTopK::nulls_first`] says, NaN greater
    /// than every number, and *every* row tied with the `k`-th one (a later
    /// sort key may choose among them). The distance is the engine's, so an
    /// index that computes it differently must return the rows its error
    /// could move over the boundary too. A row whose vector has another
    /// length than the query is always returned, since the query must fail
    /// on it. A scan that cannot promise all of this answers
    /// [`Unsupported`](Self::Unsupported).
    Superset {
        /// The most rows it returns.
        max_candidates: u64,
    },
    /// Some of the first `k` rows may be missing. Only an answer to a
    /// request with [`VectorTopK::approximate`] set; the planner ignores it
    /// otherwise.
    Approximate {
        /// The most rows it returns.
        max_candidates: u64,
        /// The index's method, for `EXPLAIN` (`ivf_pq nprobes=20`).
        method: String,
    },
}
