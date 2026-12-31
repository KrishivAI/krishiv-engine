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
}
