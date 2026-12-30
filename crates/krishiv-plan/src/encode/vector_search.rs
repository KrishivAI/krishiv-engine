// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a `vector_search`.

use super::Encoder;
use crate::PlanNode;
use crate::VectorSearchSpec;

impl<'a> Encoder<'_, 'a> {
    /// The column, the query vector bit by bit, how many rows, whether the search is exact, and the
    /// score's column; nothing for another node. Kept out of line so the plan encoder's frame stays
    /// small.
    #[inline(never)]
    pub(super) fn vector_search(&mut self, node: &'a PlanNode) {
        if let PlanNode::VectorSearch { search, .. } = node {
            let VectorSearchSpec {
                column,
                query,
                top_k,
                exact,
                output,
            } = &**search;
            self.expr(column);
            self.len(query.0.len());
            for v in query.0.iter() {
                self.i64(i64::from(v.to_bits()));
            }
            self.i64(i64::from(*top_k));
            self.bool(*exact);
            self.bound(output);
        }
    }
}
