// SPDX-License-Identifier: Apache-2.0
//! A frame as the recompute of a materialized view, and as the source of a write. A child of `dataframe` so that it reads the
//! frame's private fields and keeps `dataframe.rs` from growing (`cargo xtask file-size`).

use std::sync::Arc;

use krishiv_common::error::KrishivError;

use super::{Analysis, DataFrame};

impl DataFrame {
    /// This frame as the recompute of a materialized view: the rows a limit keeps among tied ones
    /// are those a refresh from changes keeps
    /// ([`Session::physical_refresh`](crate::session::Session::physical_refresh)), and no cached
    /// relation or result, which may hold another choice, is read or filled. The rows are stored
    /// with the source versions they came from, and a cached relation may also be older than the
    /// version a table has now.
    pub(crate) fn refreshing(mut self) -> Self {
        self.refreshing = true;
        self
    }

    /// Whether [`Self::refreshing`] was called on this frame or the one it derives from.
    pub(crate) fn is_refreshing(&self) -> bool {
        self.refreshing
    }

    /// This frame as the source of a write that runs it: every run passes the write guard
    /// ([`refuse_guarded_write`](crate::access::refuse_guarded_write)) on the analysis it runs.
    /// The check is part of the run, so the rows written are those of a checked analysis whatever
    /// the catalog, the configuration or the policy answers between two runs. Frames derived from
    /// this one keep it.
    pub(crate) fn write_checked(mut self) -> Self {
        self.write_checked = true;
        self
    }

    /// `analysis`, the one an action runs, when this frame may run it.
    pub(super) fn refuse_unwritable(
        &self,
        analysis: Arc<Analysis>,
    ) -> Result<Arc<Analysis>, KrishivError> {
        if self.write_checked {
            crate::access::refuse_guarded_write(&self.session, &analysis.analyzed)?;
        }
        Ok(analysis)
    }
}
