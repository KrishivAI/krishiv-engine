// SPDX-License-Identifier: Apache-2.0

//! The fields of the two search nodes, held behind a box. Inline they widen [`PlanNode`], and the
//! derived `Debug` of a plan at the depth cap then overflows a 2 MiB thread stack.
//!
//! [`PlanNode`]: super::PlanNode

use std::sync::Arc;

use super::QueryVector;
use crate::{BoundColumn, Expr};

/// What a [`PlanNode::VectorSearch`](super::PlanNode::VectorSearch) searches its input for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorSearchSpec {
    /// The vector column of the input.
    pub column: Arc<Expr>,
    /// The vector searched for: finite and not empty.
    pub query: QueryVector,
    /// Rows returned at most.
    pub top_k: u32,
    /// Read every row instead of an index's candidates.
    pub exact: bool,
    /// The `score` column, after the input's columns.
    pub output: BoundColumn,
}

/// What a [`PlanNode::KeywordSearch`](super::PlanNode::KeywordSearch) searches its input for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeywordSearchSpec {
    /// The text column of the input.
    pub column: Arc<Expr>,
    /// The different words searched for, as the tokenizer cuts them.
    pub words: Arc<[String]>,
    /// The statistics of the input the scores use when no index has them, a scalar subquery: its
    /// texts, their words, then for each of `words` the texts that have it.
    pub stats: Arc<Expr>,
    /// Rows returned at most.
    pub top_k: u32,
    /// Read every row instead of an index's candidates.
    pub exact: bool,
    /// The `score` column, after the input's columns.
    pub output: BoundColumn,
}
