// SPDX-License-Identifier: Apache-2.0
//! The handles a plan keeps alive for as long as it lives ([`LogicalPlan::keeping`]).

use std::any::Any;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;

use super::LogicalPlan;

/// What the holder of a plan keeps alive (see [`LogicalPlan::keeping`]).
#[derive(Clone)]
pub(super) struct KeepAlive(
    #[expect(dead_code, reason = "held only to be dropped with the plan")]
    pub(super)  Option<Arc<[Arc<dyn Any + Send + Sync>]>>,
);

// The plan only holds and drops the handles, so it cannot observe one a panic left half changed.
impl UnwindSafe for KeepAlive {}
impl RefUnwindSafe for KeepAlive {}

impl LogicalPlan {
    /// The same relation, holding `handles` until its last clone is dropped: the temporary views and
    /// caches a DataFrame reads must outlive the frame when its plan becomes a subquery of another one.
    /// Comparison, `Debug` and the encodings ignore them. A rule that rebuilds the relation may drop them,
    /// so the unanalyzed plan is what holds them.
    #[must_use]
    pub fn keeping(mut self, handles: Vec<Arc<dyn Any + Send + Sync>>) -> Self {
        if !handles.is_empty() {
            self.keep = KeepAlive(Some(Arc::from(handles)));
        }
        self
    }
}
