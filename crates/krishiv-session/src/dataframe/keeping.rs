// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::keeping`: resources a frame owns for as long as it is used.

use std::sync::Arc;

use super::DataFrame;

impl DataFrame {
    /// This frame, owning `resources` too: they live as long as it, the frames derived from it and
    /// its running queries do (a Python data source's [`SourceGuard`](crate::SourceGuard)), and so does a
    /// subquery column made of it (the bindings' temporary tables).
    #[must_use]
    pub fn keeping(
        mut self,
        resources: impl IntoIterator<Item = Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        self.keep.extend(resources);
        self
    }

    /// Takes over what `other`, read by this frame's plan, holds: its deferred error and the
    /// tables it keeps.
    pub(super) fn hold(&mut self, other: &Self) {
        if self.invalid.is_none() {
            self.invalid.clone_from(&other.invalid);
        }
        // A handle both frames hold (a join of a frame with one derived from it) is kept once.
        for k in &other.keep {
            if !self.keep.iter().any(|have| Arc::ptr_eq(have, k)) {
                self.keep.push(Arc::clone(k));
            }
        }
    }
}
