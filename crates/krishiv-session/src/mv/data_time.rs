// SPDX-License-Identifier: Apache-2.0
//! The data time of a view: the moment up to which its rows hold every commit of its sources
//! (design `P4-FEB-2-data-time`).
//!
//! A plain table was complete up to the clock read before the refresh resolved its version. A
//! source that is itself a view is complete only up to its own data time. A version named by
//! time travel cannot fall behind, so it takes no part.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::mv::store::{MvState, MvStorage, StoredMv};

/// The clock, in microseconds since the Unix epoch.
pub(super) fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// What a refresh knows before it resolves any source: the clock and every view's data time.
///
/// Both are read first, so a commit that lands in between makes the data time too old, never
/// too new.
pub(super) struct Before {
    now_us: i64,
    /// By the root of the view's table; `None` for a view whose data time is unknown.
    views: HashMap<String, Option<i64>>,
}

/// A table's root in one spelling: `file:/t`, `file:///t` and `file:///t/` are one table.
pub(crate) fn root_key(root: &str) -> String {
    let root = url::Url::parse(root).map_or_else(|_| root.to_owned(), String::from);
    root.trim_end_matches('/').to_owned()
}

impl Before {
    pub(super) fn new(now_us: i64, views: &[StoredMv]) -> Self {
        let views = views
            .iter()
            .map(|v| {
                let MvStorage::Lake { location, .. } = &v.entry.storage;
                (root_key(location), v.entry.state.data_time_us)
            })
            .collect();
        Self { now_us, views }
    }

    /// The data time of a query that reads the latest version of the tables at `roots`: the
    /// oldest of theirs, `None` when one of them is unknown.
    fn data_time<'a>(&self, roots: impl IntoIterator<Item = &'a str>) -> Option<i64> {
        roots.into_iter().try_fold(self.now_us, |oldest, root| {
            match self.views.get(&root_key(root)) {
                Some(view) => view.map(|t| t.min(oldest)),
                None => Some(oldest),
            }
        })
    }

    /// Records in `state` the times of a refresh of `query` that read `sources`, each a table's
    /// root and the time of the commit it was read at.
    ///
    /// The data time does not go back while the definition stays the same: the rows of the
    /// earlier refresh were complete up to it, whatever the clock says now.
    pub(super) fn record(
        &self,
        state: &mut MvState,
        query: &str,
        sources: &[(String, Option<i64>)],
    ) {
        let new = self.data_time(sources.iter().map(|(root, _)| root.as_str()));
        let same = state.refreshed_def.as_deref() == Some(query);
        let old = state.data_time_us.filter(|_| same);
        state.data_time_us = new.map(|t| old.map_or(t, |old| old.max(t)));
        state.source_commit_time_us = sources.iter().filter_map(|(_, at)| *at).max();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn before(now_us: i64, views: &[(&str, Option<i64>)]) -> Before {
        let views = views.iter().map(|(r, t)| (root_key(r), *t)).collect();
        Before { now_us, views }
    }

    #[test]
    fn plain_and_pinned_sources_give_the_clock() {
        let b = before(50, &[("file:///v", Some(10))]);
        assert_eq!(b.data_time([]), Some(50));
        assert_eq!(b.data_time(["file:///t", "file:///u"]), Some(50));
    }

    #[test]
    fn the_oldest_view_decides_and_an_unknown_one_leaves_it_empty() {
        let views = [
            ("file:/v", Some(10)),
            ("file:///w", Some(20)),
            ("file:///x", None),
        ];
        let b = before(50, &views);
        assert_eq!(b.data_time(["file:///w/", "file:///t"]), Some(20));
        assert_eq!(b.data_time(["file:///w", "file:///v/"]), Some(10));
        assert_eq!(b.data_time(["file:///v", "file:///x"]), None);
        // A view's time ahead of this machine's clock does not move past the clock.
        assert_eq!(before(5, &views).data_time(["file:///v"]), Some(5));
    }

    #[test]
    fn each_refresh_moves_the_time_to_its_clock() {
        let source = |at| [("file:///t".to_owned(), Some(at))];
        let mut state = MvState {
            refreshed_def: Some("q".to_owned()),
            ..MvState::default()
        };
        // First refresh, an idle one, then one after a new commit: (clock, commit) of each.
        for (now_us, commit) in [(50, 7), (80, 7), (95, 90)] {
            before(now_us, &[]).record(&mut state, "q", &source(commit));
            assert_eq!(state.data_time_us, Some(now_us));
            assert_eq!(state.source_commit_time_us, Some(commit));
        }
    }

    #[test]
    fn the_time_goes_back_only_with_another_definition() {
        let state = MvState {
            refreshed_def: Some("q".to_owned()),
            data_time_us: Some(90),
            ..MvState::default()
        };
        let sources = [
            ("file:///t".to_owned(), Some(7)),
            ("file:///u".to_owned(), Some(9)),
            ("file:///w".to_owned(), None),
        ];
        let mut same = state.clone();
        before(50, &[]).record(&mut same, "q", &sources);
        assert_eq!(same.data_time_us, Some(90));
        assert_eq!(same.source_commit_time_us, Some(9));
        let mut other = state.clone();
        before(50, &[]).record(&mut other, "r", &[]);
        assert_eq!(other.data_time_us, Some(50));
        assert_eq!(other.source_commit_time_us, None);
        let mut unknown = state;
        before(50, &[("file:///t", None)]).record(&mut unknown, "q", &sources);
        assert_eq!(unknown.data_time_us, None);
    }
}
