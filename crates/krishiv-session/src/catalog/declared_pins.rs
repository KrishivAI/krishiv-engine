// SPDX-License-Identifier: Apache-2.0
//! The snapshots that a pipeline's refresh may read of declared catalogs' tables. A table that an earlier dataset of
//! the run committed has to be read at that commit: inside [`scope`], opening the current version of such a table
//! fails when another write moved it on.
//!
//! The pins are a task-local, as in `delta/pins.rs`; a query's run on the session's executor gets them through
//! [`carried`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::planner::TableIdentity;

use super::declared::relation_id;

/// The snapshot id of each pinned table, by the table's own id.
type Pins = BTreeMap<String, i64>;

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

/// Checks that `identity`, what the current read of the table `name` opened, is at the table's pin, if it has one.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for another snapshot.
pub(super) fn check(identity: Option<&TableIdentity>, name: &[String]) -> Result<(), KrishivError> {
    let pin = identity
        .and_then(|found| found.table_uuid.as_ref())
        .and_then(|id| CURRENT.try_with(|pins| pins.get(id).copied()).ok()?);
    let Some(pin) = pin else {
        return Ok(());
    };
    let opened = identity.and_then(|found| found.snapshot_id.as_deref());
    if opened.and_then(|id| id.parse().ok()) == Some(pin) {
        return Ok(());
    }
    Err(KrishivUnsupportedFeature {
        feature: format!(
            "reading {} at the snapshot this pipeline run committed, after another write changed the table (run the \
             pipeline again)",
            relation_id(name)
        ),
    }
    .into())
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;

    use super::*;

    fn opened(id: &str, snapshot: Option<&str>) -> Result<(), KrishivError> {
        let mut identity = TableIdentity::default();
        identity.table_uuid = Some(id.to_owned());
        identity.snapshot_id = snapshot.map(str::to_owned);
        check(Some(&identity), &["c".to_owned(), "t".to_owned()])
    }

    #[test]
    fn a_pinned_table_opens_at_its_snapshot_only() {
        let pins = Arc::new(BTreeMap::from([("a".to_owned(), -4)]));
        block_on(scope(pins, async {
            opened("a", Some("-4")).unwrap();
            let refused = opened("a", Some("5")).unwrap_err().to_string();
            assert!(refused.contains("run the pipeline again"), "{refused}");
            opened("a", None).unwrap_err();
            opened("b", Some("5")).unwrap();
            check(None, &[]).unwrap();
            // As on a task of the executor.
            let spawned = carried(async { opened("a", Some("5")) });
            spawned.await.unwrap_err();
        }));
        opened("a", Some("5")).unwrap();
    }
}
