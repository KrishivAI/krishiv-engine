// SPDX-License-Identifier: Apache-2.0
//! Node values that compare floating point numbers bit for bit, so a plan stays `Eq`.

use std::sync::Arc;

#[cfg(doc)]
use super::PlanNode;

/// The kept range `[lower, upper)` of a [`PlanNode::Sample`]'s draws,
/// compared bit for bit (so a plan stays `Eq`).
#[derive(Debug, Clone, Copy)]
pub struct SampleBounds {
    /// Inclusive lower bound (Spark's `lowerBound`).
    pub lower: f64,
    /// Exclusive upper bound (Spark's `upperBound`).
    pub upper: f64,
}

impl PartialEq for SampleBounds {
    fn eq(&self, other: &Self) -> bool {
        self.lower.to_bits() == other.lower.to_bits()
            && self.upper.to_bits() == other.upper.to_bits()
    }
}

impl Eq for SampleBounds {}

/// The query vector of a [`PlanNode::VectorSearch`], compared bit for bit (so a plan stays `Eq`).
#[derive(Debug, Clone)]
pub struct QueryVector(pub Arc<[f32]>);

impl PartialEq for QueryVector {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(other.0.iter())
                .all(|(a, b)| a.to_bits() == b.to_bits())
    }
}

impl Eq for QueryVector {}
