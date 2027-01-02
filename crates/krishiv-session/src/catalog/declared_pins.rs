// SPDX-License-Identifier: Apache-2.0
//! The snapshots that a pipeline's refresh may read of declared catalogs' tables. A table that an earlier dataset of
//! the run committed has to be read at that commit: inside [`scope`], opening the current version of such a table
//! fails when another write moved it on, and when its name now means another table.
//!
//! The pins are a task-local, as in `delta/pins.rs`; a query's run on the session's executor gets them through
//! [`carried`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::planner::TableIdentity;

use super::declared::relation_id;
use crate::pipelines::folded;

/// The tables that a pipeline run committed.
///
/// Names are compared without letter case, whatever the session's setting is: a catalog's own name is always found in
/// any case, and only the server knows whether it tells `T` from `t`. So on a server that does, a run that committed
/// `T` refuses to read `t`, a table it did not commit, rather than read a table made again under the pinned name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pins {
    /// The snapshot id of each, by the table's own id.
    by_id: BTreeMap<String, i64>,
    /// The ids of those with one folded name.
    by_name: BTreeMap<Vec<String>, BTreeSet<String>>,
}

impl Pins {
    /// Pins the table `name`, whose own id is `table_id`, to `snapshot`.
    pub(crate) fn pin(&mut self, name: &[String], table_id: &str, snapshot: i64) {
        let ids = self.by_name.entry(fold(name)).or_default();
        ids.insert(table_id.to_owned());
        self.by_id.insert(table_id.to_owned(), snapshot);
    }

    #[cfg(feature = "delta")]
    pub(crate) fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// The snapshot that the table with this id has to be read at.
    pub(crate) fn snapshot(&self, table_id: &str) -> Option<i64> {
        self.by_id.get(table_id).copied()
    }

    /// Whether `versions`, `<table id>@<version>` by root, has every pinned table in it at its pin.
    #[cfg(feature = "delta")]
    pub(crate) fn hold_for(&self, versions: &BTreeMap<String, String>) -> bool {
        versions.values().all(|read| {
            read.rsplit_once('@').is_none_or(|(id, version)| {
                self.snapshot(id)
                    .is_none_or(|pin| version.parse() == Ok(pin))
            })
        })
    }

    /// Checks that `name`, which opened as `identity`, is still the table this run committed under it.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for another table, or one without an id.
    pub(crate) fn check_name(
        &self,
        identity: Option<&TableIdentity>,
        name: &[String],
    ) -> Result<(), KrishivError> {
        let opened = identity.and_then(|found| found.table_uuid.as_ref());
        match self.by_name.get(&fold(name)) {
            Some(committed) if !opened.is_some_and(|id| committed.contains(id)) => {
                Err(moved_on(name))
            }
            _ => Ok(()),
        }
    }

    fn check(&self, identity: Option<&TableIdentity>, name: &[String]) -> Result<(), KrishivError> {
        self.check_name(identity, name)?;
        let id = identity.and_then(|found| found.table_uuid.as_ref());
        let Some(pin) = id.and_then(|id| self.snapshot(id)) else {
            return Ok(());
        };
        let opened = identity.and_then(|found| found.snapshot_id.as_deref());
        if opened.and_then(|id| id.parse().ok()) == Some(pin) {
            return Ok(());
        }
        Err(moved_on(name))
    }
}

fn fold(name: &[String]) -> Vec<String> {
    name.iter().map(|part| folded(part, false)).collect()
}

fn moved_on(name: &[String]) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "reading {} at the snapshot this pipeline run committed, after another write changed the table (run the \
             pipeline again)",
            relation_id(name)
        ),
    }
    .into()
}

tokio::task_local! {
    static CURRENT: Arc<Pins>;
}

/// Runs `work`, whose queries may read the tables of `pins` only at their snapshots.
pub(crate) async fn scope<F: Future>(pins: Arc<Pins>, work: F) -> F::Output {
    CURRENT.scope(pins, work).await
}

/// `work` with the pins of the calling task, if it runs in a [`scope`].
pub(crate) fn carried<F: Future>(work: F) -> impl Future<Output = F::Output> {
    match CURRENT.try_with(Arc::clone) {
        Ok(pins) => futures::future::Either::Left(CURRENT.scope(pins, work)),
        Err(_) => futures::future::Either::Right(work),
    }
}

/// Checks that `identity`, what the current read of the table `name` opened, is the table this run committed under
/// that name, and is at its pin, if it has one.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for another table or snapshot.
pub(super) fn check(identity: Option<&TableIdentity>, name: &[String]) -> Result<(), KrishivError> {
    // Outside a scope nothing is pinned.
    CURRENT
        .try_with(|pins| pins.check(identity, name))
        .unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;

    fn read(name: &str, id: &str, snapshot: Option<&str>) -> Result<(), KrishivError> {
        let mut identity = TableIdentity::default();
        identity.table_uuid = Some(id.to_owned());
        identity.snapshot_id = snapshot.map(str::to_owned);
        check(Some(&identity), &parts(name))
    }

    fn parts(name: &str) -> Vec<String> {
        vec!["c".to_owned(), name.to_owned()]
    }

    /// `c.T`, whose id is `a`, at snapshot -4.
    fn pinned() -> Arc<Pins> {
        let mut pins = Pins::default();
        pins.pin(&parts("T"), "a", -4);
        Arc::new(pins)
    }

    #[test]
    fn a_pinned_table_opens_at_its_snapshot_only() {
        block_on(scope(pinned(), async {
            // By its id, whatever it is called.
            for name in ["t", "other"] {
                read(name, "a", Some("-4")).unwrap();
                let refused = read(name, "a", Some("5")).unwrap_err().to_string();
                assert!(refused.contains("run the pipeline again"), "{refused}");
                read(name, "a", None).unwrap_err();
            }
            read("other", "b", Some("5")).unwrap();
            check(None, &[]).unwrap();
            // As on a task of the executor.
            let spawned = carried(async { read("t", "a", Some("5")) });
            spawned.await.unwrap_err();
        }));
        read("t", "a", Some("5")).unwrap();
    }

    #[test]
    fn a_pinned_name_opens_the_table_that_was_committed_only() {
        block_on(scope(pinned(), async {
            let refused = read("t", "b", Some("-4")).unwrap_err().to_string();
            assert!(refused.contains("run the pipeline again"), "{refused}");
            check(None, &parts("t")).unwrap_err();
            check(Some(&TableIdentity::default()), &parts("T")).unwrap_err();
        }));
        // On a server that tells them apart, one run can commit both.
        let mut both = Pins::default();
        both.pin(&parts("T"), "a", -4);
        both.pin(&parts("t"), "b", 5);
        block_on(scope(Arc::new(both), async {
            read("T", "a", Some("-4")).unwrap();
            read("t", "b", Some("5")).unwrap();
            read("t", "c", Some("5")).unwrap_err();
        }));
    }

    #[cfg(feature = "delta")]
    #[test]
    fn versions_hold_when_every_pinned_table_is_at_its_pin() {
        let mut pins = Pins::default();
        pins.pin(&parts("t"), "a", 4);
        let hold = |read: &[&str]| {
            let versions = read.iter().map(|at| ((*at).to_owned(), (*at).to_owned()));
            pins.hold_for(&versions.collect())
        };
        assert!(hold(&["a@4", "b@5"]));
        assert!(!hold(&["a@5", "b@5"]));
        assert!(hold(&["b@5"]));
    }
}
