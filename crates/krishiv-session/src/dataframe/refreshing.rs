// SPDX-License-Identifier: Apache-2.0
//! A frame as the recompute of a materialized view. A child of `dataframe` so that it reads the
//! frame's private fields and keeps `dataframe.rs` from growing (`cargo xtask file-size`).

use super::DataFrame;

impl DataFrame {
    /// This frame as the recompute of a materialized view: the rows a limit keeps among tied ones
    /// are those a refresh from changes keeps
    /// ([`Session::physical_refresh`](crate::session::Session::physical_refresh)), and no cached
    /// relation or result, which may hold another choice, is read or filled. The rows are stored
    /// with the source versions they came from, and a cached relation may also be older than the
    /// version a table has now.
    #[cfg_attr(
        not(feature = "delta"),
        expect(dead_code, reason = "only a refresh into a Delta table calls it")
    )]
    pub(crate) fn refreshing(mut self) -> Self {
        self.refreshing = true;
        self
    }

    /// Whether [`Self::refreshing`] was called on this frame or the one it derives from.
    pub(crate) fn is_refreshing(&self) -> bool {
        self.refreshing
    }
}
